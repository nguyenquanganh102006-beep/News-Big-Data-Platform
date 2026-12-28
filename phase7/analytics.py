"""Phase 7 analytical projection and revision-pinned HTTP reads."""
from contextlib import contextmanager
from collections import Counter
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
import argparse
import json
import logging
import os
from urllib.parse import parse_qs, unquote, urlsplit

import duckdb
import polars as pl

from phase6.engines.base import NAMES, Snapshot
from phase6.engines.duckdb import DuckDB
from phase6.engines.queries import projections
from phase6.integration import AnalyticsService
from phase6.synchronization.changes import key

LOG = logging.getLogger(__name__)
UTC = pl.Datetime("us", "UTC")


def schema(strings, **typed):
    return {**dict.fromkeys(strings.split(), pl.String), **typed}


SCHEMAS = {
    "events": schema(
        "event_id anchor_article_key province district ward location_full vehicles_involved "
        "aggregation_evidence review_reasons aggregation_version country region city road "
        "incident_date languages country_method",
        **dict.fromkeys("anchor_published_at first_published_at last_published_at time_occurred "
                        "created_at updated_at".split(), UTC),
        **dict.fromkeys("total_fatalities total_injuries article_count".split(), pl.Int64),
    ),
    "articles": schema(
        "article_key source url title description province district ward vehicles flags "
        "extraction_payload input_fingerprint country region city road incident_date language "
        "country_method publisher_country", published_at=UTC, ingested_at=UTC,
        fatalities=pl.Int64, injuries=pl.Int64,
    ),
    "links": schema(
        "article_key event_id decision score_details match_version config_fingerprint model_fingerprint",
        assigned_at=UTC, match_score=pl.Float64,
    ),
    "reviews": schema("article_key status reasons"),
    "catalog": schema(
        "article_key source language accident_label published_at duplicate_status collected_at "
        "filter_version duplicate_algorithm", is_duplicate=pl.Boolean, pub_date=UTC,
    ),
    "extracted": schema(
        "article_key language source published_at extraction_version incident_date incident_time_text "
        "location_text country country_method city province district region ward road evidence_json",
        review_reasons=pl.List(pl.String), vehicles=pl.List(pl.String),
        fatalities=pl.Int64, injuries=pl.Int64,
    ),
}
QUERY_IDS = frozenset({"Q1", "Q2", "Q3", "Q4", "Q5", "Q6", "Q7", "Q8", "Q9", "AQ6.H2"})


def _value(value, dtype):
    if value is None:
        return None
    if dtype == UTC and isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    if isinstance(dtype, pl.List) and isinstance(value, str):
        return json.loads(value)
    if dtype == pl.String and isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    if dtype == pl.String and isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def frame(name, rows):
    spec = SCHEMAS[name]
    records = []
    pk = key(name)
    for row in rows:
        identifier = row.get(pk, row.get("_id"))
        if not isinstance(identifier, str) or not identifier or row.get("_id", identifier) != identifier:
            raise ValueError(f"Invalid projection identity for {name}")
        records.append({field: _value(identifier if field == pk else row.get(field), dtype)
                        for field, dtype in spec.items()})
    result = pl.from_dicts(records, schema=spec)
    if result[pk].n_unique() != result.height:
        raise ValueError(f"Duplicate projection identity for {name}")
    return result


class Projection(DuckDB):
    """One writer process per database. Reader threads pin committed revisions."""

    def __init__(self, path, memory_limit="384MiB"):
        super().__init__()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = duckdb.connect(str(path), config={
            "threads": 2, "memory_limit": memory_limit, "preserve_insertion_order": False,
        })
        self.db.execute("SET TimeZone='UTC'")
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS projection_head (
                singleton BOOLEAN PRIMARY KEY CHECK (singleton),
                revision BIGINT NOT NULL, operation_id VARCHAR NOT NULL,
                committed_at TIMESTAMPTZ NOT NULL
            )
        """)
        stored = self.db.execute(
            "SELECT revision, committed_at FROM projection_head"
        ).fetchone()
        if stored:
            self._current = Snapshot("gold", stored[1].isoformat(), SCHEMAS, stored[0])

    @property
    def revision(self):
        with self._lock:
            return self._current.revision if self._current else None

    @contextmanager
    def _transaction(self):
        with self.db.cursor() as cursor:
            cursor.execute("BEGIN TRANSACTION")
            try:
                yield cursor
                cursor.execute("COMMIT")
            except BaseException:
                cursor.execute("ROLLBACK")
                raise

    def _publish(self, cursor, revision, operation_id, timestamp):
        cursor.execute("""
            INSERT INTO projection_head VALUES (true, ?, ?, ?)
            ON CONFLICT (singleton) DO UPDATE SET revision = excluded.revision,
                operation_id = excluded.operation_id, committed_at = excluded.committed_at
        """, [revision, operation_id, timestamp])

    def rebuild(self, revision, documents, timestamp):
        frames = projections({name: frame(name, documents.get(name, ())) for name in NAMES})
        with self._writer, self._lock:
            if self._current and revision < self._current.revision:
                raise ValueError("Cannot rebuild an older revision")
            self._blocked = True
            try:
                self._lock.wait_for(lambda: not self._active)
                with self._transaction() as cursor:
                    cursor.execute("CREATE SCHEMA IF NOT EXISTS gold")
                    for name, rows in frames.items():
                        cursor.register("incoming", rows.to_arrow())
                        cursor.execute(f'CREATE OR REPLACE TABLE gold."{name}" AS SELECT * FROM incoming')
                        cursor.execute(f'ALTER TABLE gold."{name}" ADD PRIMARY KEY ({key(name)})')
                        cursor.unregister("incoming")
                    self._publish(cursor, revision, "snapshot", timestamp)
                self._current = Snapshot("gold", timestamp.isoformat(), SCHEMAS, revision)
            finally:
                self._blocked = False
                self._lock.notify_all()

    def apply_revision(self, change):
        revision, operation = change["_id"], change["operation_id"]
        timestamp = change["committed_at"]
        upserts, deletes = change.get("upserts", {}), change.get("deletes", {})
        if set(upserts).union(deletes) - set(NAMES):
            raise ValueError("Unexpected table in Gold outbox")
        patches = {name: frame(name, rows) for name, rows in upserts.items()}
        with self._writer, self._lock:
            current = self._current
            if current is None:
                raise RuntimeError("Initialize the projection before replay")
            if revision <= current.revision:
                if revision == current.revision:
                    with self.db.cursor() as cursor:
                        previous = cursor.execute("SELECT operation_id FROM projection_head").fetchone()[0]
                    if previous not in {operation, "snapshot"}:
                        raise ValueError("Conflicting replay")
                return False
            if revision != current.revision + 1:
                raise ValueError("Gold outbox revision gap")
            article_ids = set()
            for name in ("articles", "catalog", "links", "extracted"):
                article_ids.update(deletes.get(name, ()))
                if name in patches:
                    article_ids.update(patches[name]["article_key"])
            with self._transaction() as cursor:
                subset = {}
                for name, spec in SCHEMAS.items():
                    pk = key(name)
                    affected = set(article_ids if pk == "article_key" else ())
                    affected.update(deletes.get(name, ()))
                    if name in patches:
                        affected.update(patches[name][pk])
                    columns = ", ".join(f'"{column}"' for column in spec)
                    original = pl.from_arrow(cursor.execute(
                        f'SELECT {columns} FROM gold."{name}" WHERE {pk} IN (SELECT unnest(?))',
                        [sorted(affected)],
                    ).to_arrow_table()).cast(spec)
                    removed = list(deletes.get(name, ()))
                    if name in patches:
                        removed.extend(patches[name][pk])
                    rows = original.filter(~pl.col(pk).is_in(removed))
                    subset[name] = rows.vstack(patches[name]) if name in patches else rows
                    cursor.execute(f'DELETE FROM gold."{name}" WHERE {pk} IN (SELECT unnest(?))',
                                   [sorted(affected)])
                for name, rows in projections(subset).items():
                    if rows.height:
                        cursor.register("incoming", rows.to_arrow())
                        cursor.execute(f'INSERT INTO gold."{name}" BY NAME SELECT * FROM incoming')
                        cursor.unregister("incoming")
                self._publish(cursor, revision, operation, timestamp)
            self._current = Snapshot("gold", timestamp.isoformat(), SCHEMAS, revision)
            return True

    def close(self):
        self.db.close()


def _snapshot_time(db, revision):
    if not revision:
        return datetime(1970, 1, 1, tzinfo=timezone.utc)
    marker = db.revisions.find_one({"_id": revision}, {"committed_at": 1})
    if not marker:
        raise RuntimeError("Gold snapshot revision lacks a timestamp")
    return marker["committed_at"]


def sync_once(db, projection):
    """Handle new files and retention gaps by rebuilding a consistent Mongo snapshot."""
    from phase7.gold import GoldStore
    from pymongo.read_concern import ReadConcern

    db = db.with_options(read_concern=ReadConcern("majority"))
    revision = projection.revision
    if revision is not None:
        # Read head first so concurrent commits can't look like a retention gap.
        current_head = db.head.find_one({"_id": "gold"}, {"revision": 1})
        if current_head is None:
            raise RuntimeError("Gold head is unavailable")
        remote_revision = current_head["revision"]
        if remote_revision < revision:
            raise RuntimeError("Gold revision moved backward")
        count = 0
        changes = db.revisions.find({"_id": {"$gt": revision}}).sort("_id", 1).limit(128)
        for change in changes:
            if change["_id"] != revision + 1:
                break
            projection.apply_revision(change)
            revision = change["_id"]
            count += 1
        else:
            if count == 128 or revision >= remote_revision:
                return count
    snapshot_revision, documents = GoldStore(db).snapshot()
    projection.rebuild(snapshot_revision, documents, _snapshot_time(db, snapshot_revision))
    return 1


class LiveAnalytics(AnalyticsService):
    """Use Phase 6 dashboard response semantics with the actual committed revision."""

    def __init__(self, projection, snapshot):
        self.engine = projection
        self.key = snapshot.key
        self.metadata = {"id": f"gold:{snapshot.revision}", "watermark": snapshot.watermark}


def dashboard_params(query):
    parsed = parse_qs(query, keep_blank_values=True, max_num_fields=24)
    if any(len(values) != 1 for values in parsed.values()):
        raise ValueError("Repeat query parameters are unsupported")
    params = {key: val[0] for key, val in parsed.items()}
    for name in ("offset", "limit", "fatal_min", "injury_min"):
        if name in params:
            params[name] = int(params[name])
    if "fold" in params:
        if params["fold"] not in ("true", "false"):
            raise ValueError("Expected a boolean for fold")
        params["fold"] = params["fold"] == "true"
    return params


def crawl_inventory(medallion):
    """Report committed Bronze captures by partition, with independent provenance."""
    counts = Counter()
    for path, manifest in medallion.manifests("bronze"):
        partition = path.split("/")[1]
        counts[partition] += manifest["rows"]
    return {
        "result": [{"partition": partition, "captures": count}
                   for partition, count in sorted(counts.items())],
        "dataset_version": "hdfs-bronze",
        "revision": None,
        "unit": "capture",
        "data_semantics": "Counts by Bronze partition from committed HDFS manifests",
        "limitations": ["A capture can repeat an article. There is no shared Gold revision."],
    }


def serve(db, projection, address):
    stop = Event()
    status = {"last_success": None, "degraded": True}

    def synchronize():
        while not stop.is_set():
            delay = 2
            try:
                count = sync_once(db, projection)
                from pymongo.read_concern import ReadConcern
                source = db.with_options(read_concern=ReadConcern("majority"))
                head = source.head.find_one({"_id": "gold"}, {"revision": 1})
                source_revision = head["revision"]
                status.update(last_success=datetime.now(timezone.utc).isoformat(), degraded=False,
                              source_revision=source_revision,
                              revision_gap=max(0, source_revision-projection.revision))
                if count >= 128:
                    delay = 0
            except Exception:
                status["degraded"] = True
                LOG.exception("Gold synchronization failed")
            stop.wait(delay)

    class Handler(BaseHTTPRequestHandler):
        def reply(self, status_code, data):
            body = json.dumps(data, ensure_ascii=False, default=_json_value, allow_nan=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            url = urlsplit(self.path)
            path = unquote(url.path)
            if path == "/health":
                ready = projection.revision is not None and not status["degraded"]
                self.reply(200 if ready else 503, {**status, "revision": projection.revision})
                return
            if path == "/analytics/crawl":
                from phase7.storage import Medallion
                try:
                    if url.query:
                        raise ValueError("Crawl inventory covers all committed partitions")
                    inventory = crawl_inventory(Medallion())
                    self.reply(200, inventory)
                except ValueError:
                    self.reply(400, {"error": "invalid crawl inventory request"})
                except Exception:
                    LOG.exception("Bronze inventory failed")
                    self.reply(503, {"error": "Bronze inventory unavailable"})
                return
            if not path.startswith(("/analytics/", "/events/")):
                self.reply(404, {"error": "unknown endpoint"})
                return
            try:
                params = dashboard_params(url.query)
                with projection.pin() as pinned:
                    result = LiveAnalytics(projection, pinned).get(path, **params)
                    response = {**result, "revision": pinned.revision, **status}
                self.reply(200, response)
            except KeyError:
                self.reply(404, {"error": "unknown endpoint or event"})
            except (ValueError, TypeError):
                self.reply(400, {"error": "invalid query parameters"})
            except Exception:
                LOG.exception("Analytics query failed")
                self.reply(503, {"error": "projection unavailable"})

        def do_POST(self):
            path = urlsplit(self.path).path
            qid = unquote(path.removeprefix("/analytics/"))
            if not path.startswith("/analytics/") or qid not in QUERY_IDS:
                self.reply(404, {"error": "unknown analytical query"})
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 <= size <= 16384:
                    raise ValueError("Invalid request size")
                params = json.loads(self.rfile.read(size)) if size else {}
                with projection.pin() as pinned:
                    result = projection.execute_query(qid, params)
                    response = {"query_id": qid, "result": result, "revision": pinned.revision,
                                "as_of": pinned.watermark, **status}
                self.reply(200, response)
            except (ValueError, TypeError, KeyError):
                self.reply(400, {"error": "invalid query parameters"})
            except Exception:
                LOG.exception("Analytics query failed")
                self.reply(503, {"error": "projection unavailable"})

    worker = Thread(target=synchronize, name="gold-sync")
    with ThreadingHTTPServer(address, Handler) as server:
        worker.start()
        try:
            server.serve_forever()
        finally:
            stop.set()
            worker.join()


def _json_value(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(type(value))


def main():
    from pymongo import MongoClient

    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=os.environ.get(
        "PHASE7_MONGO_DB", os.environ.get("PHASE7_GOLD_DB", "phase7_gold")
    ))
    parser.add_argument("--path", default=os.environ.get("PHASE7_ANALYTICS_PATH", "data_artifacts/phase7/analytics.duckdb"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8084)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    with MongoClient(os.environ.get("PHASE7_MONGO_URI", "mongodb://127.0.0.1:27017"),
                     serverSelectionTimeoutMS=5000, tz_aware=True) as mongo:
        projection = Projection(args.path, os.environ.get("PHASE7_DUCK_MEMORY", "384MiB"))
        try:
            serve(mongo[args.db], projection, (args.host, args.port))
        finally:
            projection.close()


if __name__ == "__main__":
    main()
