"""Exercise real ORC, BSON chunking and HDFS publication boundaries without Docker."""

from collections import defaultdict
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

from bson import BSON

from news_platform.storage import backup as backup
from news_platform.storage.medallion import Medallion, digest, json_bytes


class Files(dict):
    def publish(self, key, data):
        if self.setdefault(key, data) != data:
            raise ValueError("Immutable file changed")

    def read(self, key):
        if key not in self:
            raise FileNotFoundError(key)
        return self[key]


class BackupTests(TestCase):
    def setUp(self):
        self.files = Files(seed=b"")
        self.store = Medallion(self.files)

    def snapshot(self):
        def capture(db, folder):
            for name in backup.COLLECTIONS:
                (folder / name).write_bytes(b"")
            (folder / "head").write_bytes(BSON.encode({"_id": "gold", "revision": 8}))
            return {"revision": 8}, {}

        with patch.object(backup, "_capture", capture):
            return backup.export_snapshot(None, self.store)

    def test_chunked_bson_roundtrip_across_orc_shards(self):
        docs = [
            {
                "_id": 1,
                "committed_at": datetime(2026, 12, 1),
                "payload": b"\x00\xff" * 500,
                "nested": {"title": "Tin tức"},
            },
            {"_id": 2, "content": "More"},
        ]
        with TemporaryDirectory() as folder:
            path = Path(folder) / "events"
            path.write_bytes(b"".join(BSON.encode(doc) for doc in docs))
            with patch.object(backup, "CHUNK", 140), patch.object(backup, "SHARD_BYTES", 350):
                info = backup._export_table(self.store, "events", path, 8)
        self.assertGreater(len(info["shards"]), 1)
        desc = {"revision": 8, "tables": {"events": info}}
        self.assertEqual(list(backup._documents(self.store, desc, "events")), docs)
        info["shards"].pop()
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            list(backup._documents(self.store, desc, "events"))

    def test_content_addressing_and_index_corruption(self):
        path = self.snapshot()
        self.assertEqual(self.snapshot(), path)
        self.assertEqual(backup.silver_index(self.store, path), [])
        desc = backup._descriptor(self.store, path)
        self.files[desc["silver_index"]] = b"[{}]"
        with self.assertRaisesRegex(ValueError, "Silver index checksum"):
            backup.silver_index(self.store, path)
        self.files[path] += b" "
        with self.assertRaisesRegex(ValueError, "checksum"):
            backup._descriptor(self.store, path)
        with self.assertRaisesRegex(ValueError, "relative"):
            backup._descriptor(self.store, "../" + path)

    def test_no_descriptor_on_interrupted_write(self):
        with patch.object(self.store, "publish", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.snapshot()
        self.assertFalse(any(key.endswith(".snapshot.json") for key in self.files))

    def test_independent_index_restores_stream_and_batch_ordinals(self):
        row = {
            "article_key": "key",
            "input_fingerprint": "fp",
            "processing_version": "v3",
            "published_at": "2026-11-05T01:00:00+00:00",
        }
        stream = self.store.publish(
            "silver/stream", "2026-11-05/01", "stream", [dict(row, article_key="pending"), row]
        )
        operation = "batch-" + digest(b"sample")
        batch = self.store.publish("silver/batch", "2026-11-05", operation, [row])
        refs = defaultdict(dict)
        catalog = dict(row, _id="key", silver_manifest=stream, raw_fingerprint="fp")
        backup._record_refs(
            refs, {"source": "batch", "operation_id": operation, "upserts": {"catalog": [catalog]}}
        )
        index = {x["manifest"]: x["members"] for x in backup._silver_index(self.store, refs)}
        self.assertEqual(index[batch]["key"]["ordinal"], 0)
        self.assertEqual(
            index[stream],
            {
                "key": {
                    "ordinal": 1,
                    "row_sha256": digest(json_bytes(row)),
                    "processing_version": "v3",
                }
            },
        )
        refs[stream]["key"] = "changed"
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            list(backup._silver_index(self.store, refs))

    def test_restore_failure_cleans_only_owned_database(self):
        path = self.snapshot()
        client = Mock()
        client.list_database_names.return_value = ["phase7_gold"]
        with (
            patch.object(backup, "GoldStore"),
            patch.object(backup, "_load", side_effect=ValueError),
        ):
            with self.assertRaises(ValueError):
                backup.verify_restore(client, self.store, path, retain=True)
        name = client.get_database.call_args.args[0]
        self.assertRegex(name, "^phase77_restore_[a-f0-9]{32}$")
        client.drop_database.assert_called_once_with(name)

    def test_retention_is_opt_in_after_verification(self):
        path = self.snapshot()
        for retain in (False, True):
            client = Mock()
            client.list_database_names.return_value = []
            with (
                patch.object(backup, "GoldStore"),
                patch.object(backup, "_load"),
                patch.object(backup, "_verify", return_value={"revision": 8}),
            ):
                result = backup.verify_restore(client, self.store, path, retain=retain)
            if retain:
                self.assertRegex(result["restored_database"], "^phase77_restore_[a-f0-9]{32}$")
                client.drop_database.assert_not_called()
            else:
                client.drop_database.assert_called_once_with(result["temporary_database"])

    def test_daily_only_marks_verified_backup(self):
        db = Mock()
        db.head.find_one.return_value = {"revision": 0}
        self.assertEqual(backup.daily(db, self.store)["skipped"], "empty_gold")
        db.head.find_one.return_value = {"revision": 8}
        path = self.snapshot()
        with (
            patch.object(backup, "export_snapshot", return_value=path) as export,
            patch.object(backup, "verify_restore", side_effect=[ValueError, {"revision": 8}]),
        ):
            with self.assertRaises(ValueError):
                backup.daily(db, self.store)
            self.assertEqual(backup.daily(db, self.store), {"revision": 8})
            self.assertEqual(backup.daily(db, self.store)["skipped"], "already_verified")
            self.assertEqual(export.call_count, 2)
