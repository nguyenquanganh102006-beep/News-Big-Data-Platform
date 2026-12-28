"""Flink's synchronous commit endpoint using the A2 V2 article kernel."""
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

from a2 import processing
from a2.metrics import observe_stages
from phase7.telemetry import ENABLED, stage
from a2.state import State
from preprocessors.content_dedup import RESULT_COLUMNS
from phase7.a2_kernel import portable, propose_gold
from phase7.gold import GoldStore, RevisionConflict
from phase7.relay import DEAD_LETTER, connect_broker, mongo, normalized_bronze
from phase7.storage import Medallion, digest, json_bytes


LOG = logging.getLogger("phase7.stream")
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
        if (message["schema_version"] != 2 or not isinstance(article, dict)
                or not manifest.startswith("bronze/") or not manifest.endswith(".manifest.json")
                or int(ordinal) < 0 or not re.fullmatch("[0-9a-f]{64}", checksum)
                or message["message_id"] != identity):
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
                    [key, json_bytes(previous["raw_observation"]).decode(), previous["raw_fingerprint"],
                     previous["bronze_reference"]],
                )
            state.ingest([SimpleNamespace(topic="phase7", partition=0, offset=0, value=json_bytes(message))])
            result = state.db.execute("SELECT status,error FROM kafka_messages").fetchone()
            if result[0] == "quarantined":
                raise InvalidArticle(result[1])
            raw, fingerprint, bronze = state.db.execute(
                "SELECT payload,fingerprint,bronze_reference FROM raw_articles WHERE article_key=?", [key]
            ).fetchone()
            return json.loads(raw), fingerprint, bronze
        finally:
            state.close()


def features(raw, fingerprint, annotations, workdir, enrich):
    defaults = {"is_duplicate": False, "duplicate_status": "unchecked"}
    frame = pl.DataFrame([dict(raw, input_fingerprint=fingerprint)], infer_schema_length=None)
    frame = frame.with_columns(
        pl.col("pub_date").str.to_datetime(time_zone="UTC").alias("published_at"),
        *[pl.lit(defaults.get(name), dtype=dtype).alias(name) for name, dtype in RESULT_COLUMNS.items()],
    )
    return processing.process_rows(frame, workdir, annotations, enrich, {}).with_columns(
        pl.col("normalized_url").alias("url"), pl.col("location_text").alias("location"),
        pl.col("evidence_json").alias("extraction_evidence"),
        pl.lit(processing.version()).alias("processing_version"),
    )


class StreamProcessor:
    def __init__(self, store, storage, workdir, *, enrich=True):
        self.store = store
        self.storage = storage
        self.workdir = Path(workdir)
        self.enrich = enrich
        self.annotations = processing.review_annotations()

    def commit(self, payload, *, late=False):
        message = decode(payload)
        operation = "stream-" + message["message_id"] + "-" + digest(payload)
        prefix = "stream-" + message["message_id"] + "-"
        existing = self.store.db.revisions.find_one({"operation_id": {"$regex": "^" + prefix}})
        if existing:
            if existing["operation_id"] != operation:
                raise InvalidArticle("Message identity reused with different payload")
            return existing["_id"]

        key = message["article_key"]
        for _ in range(4):
            revision, snapshot = self.store.snapshot(article_key=key)
            previous = next((doc for doc in snapshot["catalog"] if doc["_id"] == key), None)
            with stage('normalize'):
                raw, fingerprint, bronze = normalize(message, previous)
            if previous and previous.get("raw_fingerprint") == fingerprint:
                # Preserve a batch-corrected label and event association when the
                # observable input has not changed.
                next_catalog = dict(previous, raw_observation=raw)
                upserts, deletes = {"catalog": [next_catalog]}, {}
            else:
                with stage('features'), observe_stages(stage if ENABLED else None):
                    silver = features(raw, fingerprint, self.annotations, self.workdir, self.enrich)
                row = portable(silver.row(0, named=True))
                day, hour = row["published_at"][:10], row["published_at"][11:13]
                provenance = dict(row, bronze_reference=bronze, message_id=message["message_id"])
                manifest = self.storage.publish("silver/stream", f"{day}/{hour}",
                    message["message_id"] + "-" + digest(json_bytes(provenance)), [provenance])
                upserts, deletes = propose_gold(snapshot, silver, 4)
                next_catalog = dict(row, _id=key, bronze_reference=bronze,
                                    raw_observation=raw, raw_fingerprint=fingerprint,
                                    silver_manifest=manifest)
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
        channel.basic_publish(exchange="", routing_key=DEAD_LETTER, body=body, mandatory=True,
                              properties=pika.BasicProperties(delivery_mode=2, message_id=identity))
        database["quarantine_receipts"].update_one(
            {"_id": identity}, {"$setOnInsert": {"received_at": datetime.now(timezone.utc)}}, upsert=True)
    finally:
        connection.close()


def serve(processor, database, host, port):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200 if self.path == "/health" else 404)
            self.end_headers()

        def do_POST(self):
            if self.path != "/commit":
                self.send_error(404)
                return
            length = self.headers.get("Content-Length", "")
            if not length.isdecimal() or not 0 < int(length) <= MAX_BYTES:
                self.send_error(413)
                return
            payload = self.rfile.read(int(length))
            try:
                try:
                    with stage('worker_request'):
                        processor.commit(payload, late=self.headers.get("X-Phase7-Late") == "true")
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
        processor = StreamProcessor(store, Medallion(), os.environ.get("PHASE7_STREAM_WORKDIR", "/work"),
                                    enrich=os.environ.get("PHASE7_ENRICH", "1") == "1")
        serve(processor, database, "0.0.0.0", int(os.environ.get("PHASE7_STREAM_PORT", "8091")))
    finally:
        client.close()


if __name__ == "__main__":
    main()
