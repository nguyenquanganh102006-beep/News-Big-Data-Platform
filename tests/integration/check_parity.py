"""Exercise the real Mongo writer in a disposable database against A2 DuckDB."""

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
import argparse
import json

from pymongo import MongoClient

from news_platform.common.gold import apply_gold
from news_platform.batch.repository import CanonicalRepository
from news_platform.matching.kernel import TABLES, public
from news_platform.database.gold import GoldStore
from news_platform.streaming.relay import envelope
from news_platform.batch.schedule import backfill
from news_platform.storage.medallion import Medallion, json_bytes
from news_platform.streaming.worker import StreamProcessor, features, normalize
from tests.integration.test_stream import MemoryFiles, article


def fixtures():
    crash = article(
        source="6abc.com",
        link="https://6abc.com/fictional-phase7-crash-test.html",
        title="Two people killed in car crash in Philadelphia",
        description="Police said a driver and a passenger were killed in Philadelphia, Pennsylvania.",
        content="Two people died after a car crashed into a truck in Philadelphia, Pennsylvania. "
        "Officers responded to the collision on Sunday morning. "
        "Police confirmed the driver and passenger died at the scene.",
    )
    return [
        article(),
        crash,
        dict(
            crash,
            link="https://6abc.com/fictional-phase7-followup.html",
            pub_date="2026-06-14T11:00:00+00:00",
        ),
    ]


def compare(path, store):
    revision, snapshot = store.snapshot()
    repo = CanonicalRepository(path)
    counts = {}
    try:
        for name, (table, key) in TABLES.items():
            cursor = repo.connection.execute("SELECT * FROM " + table)
            columns = [column[0] for column in cursor.description]
            expected = {}
            for values in cursor.fetchall():
                row = public(dict(zip(columns, values)))
                if name != "reviews" or row["status"] == "pending":
                    expected[row[key]] = row
            actual = {row["_id"]: public(row) for row in snapshot[name]}
            if actual.keys() != expected.keys():
                raise AssertionError(f"{name} identities disagree at {revision}")
            for identity, row in expected.items():
                errors = [col for col, value in row.items() if value != actual[identity].get(col)]
                if errors:
                    raise AssertionError(f"{name} at {revision}: {errors}")
            counts[name] = len(expected)
    finally:
        repo.close()
    return counts


def verify(uri):
    with MongoClient(uri, serverSelectionTimeoutMS=5000) as client, TemporaryDirectory() as folder:
        database = "phase7_parity_" + uuid4().hex
        store = GoldStore(client[database])
        path = Path(folder) / "reference.duckdb"
        storage = Medallion(MemoryFiles())
        processor = StreamProcessor(store, storage, folder, enrich=False)
        try:
            store.initialize()
            rows = fixtures()
            manifest = storage.publish("bronze", "2026-06-14", "parity", rows)
            metadata = json.loads(storage.hdfs.read(manifest))
            report = []
            for i, row in enumerate(rows):
                msg = envelope(row, manifest, metadata, i)
                payload = json_bytes(msg)
                raw, fingerprint, _ = normalize(msg, None)
                frame = features(raw, fingerprint, processor.annotations, Path(folder), False)
                apply_gold(path, frame, 4, {})
                assert processor.commit(payload) == processor.commit(payload) == i + 1
                report.append(compare(path, store))
            assert report[-1]["events"] > 0
            start, end = date(2026, 6, 14), date(2026, 6, 15)
            receipts = list(backfill(store, storage, start, end, enrich=False))
            assert receipts and receipts == list(backfill(store, storage, start, end, enrich=False))
            ((_, manifest),) = storage.manifests("silver/batch")
            import polars as pl

            frame = pl.DataFrame(storage.rows(manifest), infer_schema_length=None).with_columns(
                pl.col("published_at").str.to_datetime(time_zone="UTC")
            )
            apply_gold(path, frame, 72, {}, reconcile=True)
            return {
                "stream": report,
                "batch": compare(path, store),
                "backfill": receipts,
                "duplicates": frame["is_duplicate"].sum(),
            }
        finally:
            client.drop_database(database)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True)
    print(json.dumps(verify(parser.parse_args().uri)))
