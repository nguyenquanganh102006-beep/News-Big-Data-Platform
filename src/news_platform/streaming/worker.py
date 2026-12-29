"""Bounded parallel preparation with a single ordered A2 commit lane."""

from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass
from threading import Lock, local
from struct import unpack_from
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import logging
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import polars as pl

from news_platform.common import processing
from news_platform.common.metrics import observe_stages
from news_platform.common.telemetry import ENABLED, stage
from news_platform.common.state import State
from news_platform.preprocessing.content_dedup import RESULT_COLUMNS
from news_platform.matching.kernel import TABLES, portable, propose_gold
from news_platform.database.scoped import no_match_needed, stream_snapshot
from news_platform.database.gold import GoldStore, RevisionConflict
from news_platform.streaming.relay import DEAD_LETTER, connect_broker, mongo, normalized_bronze
from news_platform.storage.medallion import Medallion, WebHDFS, digest, json_bytes


LOG = logging.getLogger("news_platform.streaming.worker")
MAX_BYTES = 8 * 1024 * 1024


class InvalidArticle(ValueError):
    pass


def decode(payload):
    try:
        message = json.loads(payload)
        article = message["article"]
        manifest, ordinal = message["bronze_reference"].rsplit("#", 1)
        checksum = message["bronze_sha256"]
        identity = digest(json_bytes([manifest, checksum, int(ordinal)]))
        if (
            message["schema_version"] != 2
            or not isinstance(article, dict)
            or not manifest.startswith("bronze/")
            or not manifest.endswith(".manifest.json")
            or int(ordinal) < 0
            or not re.fullmatch("[0-9a-f]{64}", checksum)
            or message["message_id"] != identity
        ):
            raise ValueError("Invalid Bronze envelope")
        return message
    except (KeyError, TypeError, ValueError, AttributeError) as error:
        raise InvalidArticle("Malformed Bronze envelope") from error


def normalize(message, previous):
    """Reuse the A2 stale capture, URL identity and RSS body rules."""
    try:
        key = normalized_bronze(message["article"])["article_key"]
    except (ValueError, KeyError, TypeError) as error:
        raise InvalidArticle("Cannot normalize article") from error
    if message.get("article_key") != key:
        raise InvalidArticle("Article key does not match Bronze")
    with TemporaryDirectory() as directory:
        state = State(Path(directory) / "state.duckdb")
        try:
            if previous and previous.get("raw_observation"):
                state.db.execute(
                    "INSERT INTO raw_articles(article_key,payload,fingerprint,bronze_reference) VALUES (?,?,?,?)",
                    [
                        key,
                        json_bytes(previous["raw_observation"]).decode(),
                        previous["raw_fingerprint"],
                        previous["bronze_reference"],
                    ],
                )
            state.ingest(
                [SimpleNamespace(topic="phase7", partition=0, offset=0, value=json_bytes(message))]
            )
            result = state.db.execute("SELECT status,error FROM kafka_messages").fetchone()
            if result[0] == "quarantined":
                raise InvalidArticle(result[1])
            raw, fingerprint, bronze = state.db.execute(
                "SELECT payload,fingerprint,bronze_reference FROM raw_articles WHERE article_key=?",
                [key],
            ).fetchone()
            return json.loads(raw), fingerprint, bronze
        finally:
            state.close()


def features(raw, fingerprint, annotations, workdir, enrich):
    defaults = {"is_duplicate": False, "duplicate_status": "unchecked"}
    frame = pl.DataFrame([dict(raw, input_fingerprint=fingerprint)], infer_schema_length=None)
    frame = frame.with_columns(
        pl.col("pub_date").str.to_datetime(time_zone="UTC").alias("published_at"),
        *[
            pl.lit(defaults.get(name), dtype=dtype).alias(name)
            for name, dtype in RESULT_COLUMNS.items()
        ],
    )
    return processing.process_rows(frame, workdir, annotations, enrich, {}).with_columns(
        pl.col("normalized_url").alias("url"),
        pl.col("location_text").alias("location"),
        pl.col("evidence_json").alias("extraction_evidence"),
        pl.lit(processing.version()).alias("processing_version"),
    )


def frames(body):
    """Validate the entire frame before any side effects, retaining byte identities."""
    items, pos = [], 0
    while pos < len(body):
        if len(items) == 64 or len(body) - pos < 5:
            raise ValueError("Invalid frame count or truncated header")
        size, late = unpack_from(">IB", body, pos)
        pos += 5
        if size > MAX_BYTES or late > 1 or pos + size > len(body):
            raise ValueError("Invalid frame length or flag")
        items.append((body[pos : pos + size], bool(late)))
        pos += size
    if not items:
        raise ValueError("Empty request")
    return items


@dataclass
class Prepared:
    previous: dict | None
    raw: dict
    fingerprint: str
    bronze: str
    silver: pl.DataFrame | None = None
    manifest: str | None = None
    provenance: dict | None = None


class StreamProcessor:
    def __init__(self, store, storage, workdir, *, enrich=True):
        self.store = store
        self.storage = storage
        self.workdir = Path(workdir)
        self.enrich = enrich
        self.annotations = processing.review_annotations()

        workers = int(os.environ.get("PHASE77_WORKERS", "1"))
        if not 1 <= workers <= 4:
            raise ValueError("Expected 1 to 4 feature workers")
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="features")
        self.local = local()
        self.cache_locks = [Lock() for _ in range(64)]

    def storage_for_thread(self):
        backend = self.storage.hdfs
        if not isinstance(backend, WebHDFS):
            return self.storage
        if not hasattr(self.local, "storage"):
            self.local.storage = Medallion(
                WebHDFS(backend.endpoint, backend.root, backend.user, backend.replication)
            )
        return self.local.storage

    def identity(self, message, payload):
        operation = "stream-" + message["message_id"] + "-" + digest(payload)
        prefix = "stream-" + message["message_id"] + "-"
        existing = self.store.db.revisions.find_one({"operation_id": {"$regex": "^" + prefix}})
        if existing:
            if existing["operation_id"] != operation:
                raise InvalidArticle("Message identity reused with different payload")
        return operation, existing

    def prepare(self, message, previous):
        with stage("normalize"):
            raw, fingerprint, bronze = normalize(message, previous)
        prepared = Prepared(previous, raw, fingerprint, bronze)
        if previous and previous.get("raw_fingerprint") == fingerprint:
            return prepared
        # A2 updates a read-modify-write body cache per publisher.
        with self.cache_locks[hash(raw["source"]) % len(self.cache_locks)]:
            with stage("features"), observe_stages(stage if ENABLED else None):
                prepared.silver = features(
                    raw, fingerprint, self.annotations, self.workdir, self.enrich
                )
        row = portable(prepared.silver.row(0, named=True))
        prepared.provenance = dict(row, bronze_reference=bronze, message_id=message["message_id"])
        return prepared

    def publish_group(self, partition, group):
        rows = [item.provenance for item in group]
        observation = digest(json_bytes(rows))
        path = self.storage_for_thread().publish("silver/stream", partition, observation, rows)
        for item in group:
            item.manifest = path

    def publish_wave(self, ready):
        groups = {}
        for item in ready:
            if item is None or item.silver is None or item.manifest is not None:
                continue
            stamp = item.provenance["published_at"]
            groups.setdefault(stamp[:10] + "/" + stamp[11:13], []).append(item)
        jobs = [self.pool.submit(self.publish_group, part, group) for part, group in groups.items()]
        wait(jobs)
        for job in jobs:
            job.result()

    def prefetch(self, payload):
        message = decode(payload)
        _, existing = self.identity(message, payload)
        if existing:
            return None
        key = message.get("article_key")
        if not isinstance(key, str):
            raise InvalidArticle("Missing article key")
        return self.prepare(message, self.store.db.catalog.find_one({"_id": key}))

    def dispatch(self, items, invalid):
        # Stop a wave at repeated keys or message IDs. Later versions must
        # normalize against their immediate committed predecessor.
        while items:
            seen, futures = set(), []
            try:
                for payload, late in items:
                    try:
                        message = decode(payload)
                        identities = {
                            ("article", str(message.get("article_key"))),
                            ("message", message["message_id"]),
                        }
                    except InvalidArticle:
                        identities = set()
                    if seen & identities:
                        break
                    seen.update(identities)
                    futures.append(self.pool.submit(self.prefetch, payload))
                ready = []
                for future in futures:
                    try:
                        ready.append(future.result())
                    except InvalidArticle:
                        ready.append(None)
                self.publish_wave(ready)
                for (payload, late), result in zip(items, futures):
                    try:
                        self.commit(payload, late=late, prepared=result.result())
                    except InvalidArticle as error:
                        invalid(payload, error)
                items = items[len(futures) :]
            finally:
                # Do not let a failed request overlap its redelivery.
                wait(futures)

    def commit(self, payload, *, late=False, prepared=None):
        message = decode(payload)
        operation, existing = self.identity(message, payload)
        if existing:
            return existing["_id"]
        key = message.get("article_key")
        if not isinstance(key, str):
            raise InvalidArticle("Missing article key")
        for _ in range(4):
            if prepared is None:
                prepared = self.prepare(message, self.store.db.catalog.find_one({"_id": key}))
                self.publish_wave([prepared])
            try:
                revision, snapshot = stream_snapshot(self.store, key, prepared)
            except RevisionConflict:
                prepared = None
                continue
            previous = next((doc for doc in snapshot["catalog"] if doc["_id"] == key), None)
            if prepared.previous != previous:
                prepared = None
                continue
            if prepared.silver is None:
                next_catalog = dict(previous, raw_observation=prepared.raw)
                upserts, deletes = {"catalog": [next_catalog]}, {}
            else:
                row = portable(prepared.silver.row(0, named=True))
                if no_match_needed(snapshot, prepared):
                    upserts = {table: [] for table in TABLES}
                    deletes = {table: [] for table in TABLES}
                else:
                    upserts, deletes = propose_gold(snapshot, prepared.silver, 4)
                next_catalog = dict(
                    row,
                    _id=key,
                    bronze_reference=prepared.bronze,
                    raw_observation=prepared.raw,
                    raw_fingerprint=prepared.fingerprint,
                    silver_manifest=prepared.manifest,
                )
                upserts["catalog"] = [next_catalog]
                if row["accident_label"] == "accident":
                    upserts["extracted"] = [dict(row, _id=key)]
                elif any(doc["_id"] == key for doc in snapshot["extracted"]):
                    deletes["extracted"] = [key]
            next_catalog["late_arrival"] = late or bool(next_catalog.get("late_arrival"))
            try:
                return self.store.commit(operation, revision, upserts, deletes, source="stream")
            except RevisionConflict:
                LOG.info("Retrying stream commit after concurrent Gold update")
        raise RevisionConflict("Stream commit remained stale after four attempts")


def quarantine(database, storage, payload, reason):
    """Archive invalid bytes before publishing a small actionable DLQ reference."""
    import pika

    identity = digest(payload)
    if database["quarantine_receipts"].find_one({"_id": identity}):
        return
    location = f"quarantine/{identity}.json"
    storage.hdfs.publish(location, payload)
    connection, channel = connect_broker()
    try:
        body = json_bytes({"id": identity, "hdfs": location, "reason": reason})
        channel.basic_publish(
            exchange="",
            routing_key=DEAD_LETTER,
            body=body,
            mandatory=True,
            properties=pika.BasicProperties(delivery_mode=2, message_id=identity),
        )
        database["quarantine_receipts"].update_one(
            {"_id": identity},
            {"$setOnInsert": {"received_at": datetime.now(timezone.utc)}},
            upsert=True,
        )
    finally:
        connection.close()


def serve(processor, database, host, port):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200 if self.path == "/health" else 404)
            self.end_headers()

        def do_POST(self):
            batch = self.path == "/commit-batch"
            if not batch and self.path != "/commit":
                self.send_error(404)
                return
            length = self.headers.get("Content-Length", "")
            if not length.isdecimal() or not 0 < int(length) <= (
                2 * MAX_BYTES if batch else MAX_BYTES
            ):
                self.send_error(413)
                return
            payload = self.rfile.read(int(length))
            if len(payload) != int(length):
                self.send_error(400)
                return
            if batch:
                try:
                    items = frames(payload)
                except ValueError:
                    self.send_error(400)
                    return
            try:
                try:
                    with stage("worker_request"):
                        if batch:
                            processor.dispatch(
                                items,
                                lambda data, err: quarantine(
                                    database, processor.storage, data, str(err)
                                ),
                            )
                        else:
                            processor.commit(
                                payload, late=self.headers.get("X-Phase7-Late") == "true"
                            )
                except InvalidArticle as error:
                    quarantine(database, processor.storage, payload, str(error))
            except Exception:
                LOG.exception("Durable stream processing failed; request must be replayed")
                self.send_error(503)
                return
            self.send_response(204)
            self.end_headers()

    with HTTPServer((host, port), Handler) as server:
        server.serve_forever()


def main():
    logging.basicConfig(level=logging.INFO)
    client, database = mongo()
    try:
        store = GoldStore(database)
        store.initialize()
        processor = StreamProcessor(
            store,
            Medallion(),
            os.environ.get("PHASE7_STREAM_WORKDIR", "/work"),
            enrich=os.environ.get("PHASE7_ENRICH", "1") == "1",
        )
        serve(processor, database, "0.0.0.0", int(os.environ.get("PHASE7_STREAM_PORT", "8091")))
    finally:
        client.close()


if __name__ == "__main__":
    main()
