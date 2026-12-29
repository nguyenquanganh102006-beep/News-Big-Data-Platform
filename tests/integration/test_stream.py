"""Targeted tests for the Phase 7 stream delivery and revision contracts."""

import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl
from news_platform.matching.kernel import propose_gold
from news_platform.ingestion.collector import publish_source
from news_platform.streaming.relay import envelope, relay_once
from news_platform.storage.medallion import Medallion, json_bytes
from news_platform.streaming.worker import InvalidArticle, decode, features, normalize


class MemoryFiles:
    def __init__(self):
        self.data = {}

    def publish(self, key, content):
        if self.data.setdefault(key, content) != content:
            raise ValueError("Conflicting test data")

    def files(self, key):
        return sorted(name for name in self.data if name.startswith(key + "/"))

    def read(self, key):
        return self.data[key]


class Receipts:
    def __init__(self):
        self.done = set()

    def find_one(self, key):
        return key["_id"] in self.done

    def update_one(self, key, changes, *, upsert):
        self.done.add(key["_id"])


def article(**fields):
    return dict(
        {
            "source": "vnexpress",
            "title": "Tin thể thao",
            "description": "",
            "content": "Trận đấu hôm nay",
            "link": "https://vnexpress.net/a-123.html",
            "pub_date": "2026-06-14T09:00:00+00:00",
            "crawled_at": "2026-06-14T10:00:00+00:00",
        },
        **fields,
    )


def message(raw, ordinal=0):
    return envelope(raw, "bronze/2026-06-14/shard.manifest.json", {"sha256": "a" * 64}, ordinal)


class StreamTests(unittest.TestCase):
    def test_backfill_never_enters_the_live_queue(self):
        storage = Medallion(MemoryFiles())
        storage.publish("bronze", "2026-06-14", "history-v4/archive", [article()])
        live = storage.publish("bronze", "2026-06-14", "capture", [article()])
        receipts, sent = Receipts(), []
        self.assertEqual(relay_once(storage, receipts, sent.append), 1)
        self.assertEqual(receipts.done, {live})
        self.assertEqual(relay_once(storage, receipts, sent.append), 0)

    def test_collector_publishes_by_utc_publication_day(self):
        storage = Medallion(MemoryFiles())
        captured = datetime(2026, 6, 14, 10, tzinfo=timezone.utc)
        frame = pl.DataFrame([article(pub_date="2026-06-15T01:00:00+07:00")])
        self.assertEqual(publish_source(storage, "vnexpress", frame, captured), 1)
        [(path, manifest)] = list(storage.manifests("bronze"))
        self.assertTrue(path.startswith("bronze/2026-06-14/"))
        self.assertEqual(storage.rows(manifest)[0]["crawled_at"], captured.isoformat())

    def test_orc_manifest_relay_with_same_id_on_replay(self):
        storage = Medallion(MemoryFiles())
        data = [article(), article(link="https://vnexpress.net/b-2.html")]
        storage.publish("bronze", "2026-06-14", "capture", data)
        storage.publish("bronze", "2026-06-14", "capture", data)
        receipts = Receipts()
        published = []

        def interrupted(item):
            published.append(item)
            raise RuntimeError("lost confirm")

        with self.assertRaisesRegex(RuntimeError, "lost confirm"):
            relay_once(storage, receipts, interrupted)
        self.assertEqual(relay_once(storage, receipts, published.append), 2)
        self.assertEqual(relay_once(storage, receipts, published.append), 0)
        self.assertEqual(json_bytes(published[0]), json_bytes(published[1]))
        self.assertNotEqual(published[1]["message_id"], published[2]["message_id"])
        self.assertEqual(decode(json_bytes(published[0]))["article"], data[0])

    def test_reject_corrupt_shard_and_envelope(self):
        files = MemoryFiles()
        storage = Medallion(files)
        path = storage.publish("bronze", "2026-06-14", "capture", [article()])
        manifest = json.loads(files.read(path))
        files.data[manifest["path"]] = b"wrong"
        with self.assertRaisesRegex(ValueError, "checksum"):
            storage.rows(manifest)
        with self.assertRaises(InvalidArticle):
            decode(json_bytes(dict(message(article()), message_id="wrong")))

    def test_duplicate_content_check_remains_off_and_stale_capture_preserves_body(self):
        raw, fingerprint, bronze = normalize(message(article()), None)
        previous = dict(raw_observation=raw, raw_fingerprint=fingerprint, bronze_reference=bronze)
        old = article(
            crawled_at="2026-06-14T09:00:00+00:00", title="Title from stale RSS", content=""
        )
        unchanged, current, _ = normalize(message(old, 1), previous)
        self.assertEqual(current, fingerprint)
        self.assertEqual(unchanged["content"], raw["content"])
        with TemporaryDirectory() as directory:
            silver = features(unchanged, fingerprint, {}, Path(directory), False)
            self.assertEqual(silver["duplicate_status"].item(), "unchecked")
            self.assertFalse(silver["is_duplicate"].item())
            changes, deletes = propose_gold({}, silver, 4)
            self.assertFalse(any(changes.values()) or any(deletes.values()))

    def test_accident_creates_canonical_identity_and_snapshot_replay_is_unchanged(self):
        raw_article = article(
            source="6abc.com",
            link="https://6abc.com/fictional-phase7-crash-test.html",
            title="Two people killed in car crash in Philadelphia",
            description="Police said a driver and a passenger were killed in Philadelphia, Pennsylvania.",
            content="Two people died after a car crashed into a truck in Philadelphia, Pennsylvania. "
            "Officers responded to the collision on Sunday morning. "
            "Police confirmed the driver and passenger died at the scene.",
        )
        raw, fingerprint, _ = normalize(message(raw_article), None)
        with TemporaryDirectory() as directory:
            silver = features(raw, fingerprint, {}, Path(directory), False)
            self.assertEqual(silver["accident_label"].item(), "accident")
            self.assertEqual(silver["fatalities"].item(), 2)
            upserts, deletes = propose_gold({}, silver, 4, settings={"semantic_model": None})
            self.assertFalse(any(deletes.values()))
            self.assertEqual(len(upserts["events"]), 1)
            event = upserts["events"][0]
            self.assertEqual(event["country"], "United States")
            self.assertEqual(event["total_fatalities"], 2)
            self.assertEqual(upserts["links"][0]["event_id"], event["_id"])
            changed, removed = propose_gold(upserts, silver, 4, settings={"semantic_model": None})
            self.assertFalse(any(changed.values()) or any(removed.values()))


if __name__ == "__main__":
    unittest.main()
