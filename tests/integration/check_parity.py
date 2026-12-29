"""Exercise the real Mongo writer in a disposable database against the A2 matching snapshot."""

from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
import argparse
import json

from pymongo import MongoClient

from news_platform.common.gold import apply_snapshot
from news_platform.matching.snapshot import SnapshotRepository
from news_platform.matching.kernel import public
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


def compare(reference, store):
    revision, snapshot = store.snapshot()
    counts = {}
    for name, records in reference.rows.items():
        actual = {row["_id"]: public(row) for row in snapshot[name]}
        if actual.keys() != records.keys():
            raise AssertionError(f"{name} identities disagree at {revision}")
        for key, row in records.items():
            errors = [col for col, value in public(row).items() if value != actual[key].get(col)]
            if errors:
                raise AssertionError(f"{name} at {revision}: {errors}")
        counts[name] = len(records)
    return counts


def verify(uri):
    with MongoClient(uri, serverSelectionTimeoutMS=5000) as client, TemporaryDirectory() as folder:
        database = "phase7_parity_" + uuid4().hex
        store = GoldStore(client[database])
        reference = SnapshotRepository({})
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
                apply_snapshot(reference, frame, 4, {})
                assert processor.commit(payload) == processor.commit(payload) == i + 1
                report.append(compare(reference, store))
            assert report[-1]["events"] > 0
            start, end = date(2026, 6, 14), date(2026, 6, 15)
            receipts = list(backfill(store, storage, start, end, enrich=False))
            assert receipts and receipts == list(backfill(store, storage, start, end, enrich=False))
            ((_, manifest),) = storage.manifests("silver/batch")
            import polars as pl

            frame = pl.DataFrame(storage.rows(manifest), infer_schema_length=None).with_columns(
                pl.col("published_at").str.to_datetime(time_zone="UTC")
            )
            apply_snapshot(reference, frame, 72, {}, reconcile=True)
            return {
                "stream": report,
                "batch": compare(reference, store),
                "backfill": receipts,
                "duplicates": frame["is_duplicate"].sum(),
            }
        finally:
            client.drop_database(database)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True)
    print(json.dumps(verify(parser.parse_args().uri)))
