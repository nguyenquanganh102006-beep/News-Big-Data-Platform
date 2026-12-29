from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import hashlib
import json
import polars as pl

from news_platform.common.bronze_layout import entries, original_path, publish, source_files
from news_platform.common.local_orc import write_frame
from scripts.maintenance.layout_bronze import migrate


class BronzeLayoutTest(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.data = Path(tmp.name).resolve() / "data"
        self.root = self.data / "bronze"
        self.source = self.root / "history_2026" / "news"
        self.source.mkdir(parents=True)

    def capture(self, name="one", value="2026-12-29T01:00:00+07:00"):
        path = self.source / (name + ".orc")
        write_frame(pl.DataFrame({"collected_at": [value], "title": ["same"]}), path)
        return path

    def test_migration_resume_and_verify(self):
        src = self.capture()
        checkpoint = self.source / "export_checkpoint.json"
        checkpoint.write_text('{"rowid":5}')
        before = src.read_bytes()
        migrate(self.data)
        [(logical, shard, digest)] = entries(self.root)
        self.assertEqual(src, logical)
        self.assertEqual(original_path(shard), src)
        self.assertEqual(shard.parent.name, "2026-12-28")
        self.assertEqual(digest, hashlib.sha256(before).hexdigest())
        self.assertEqual(shard.read_bytes(), before)
        self.assertEqual(source_files(self.root, "history_2026"), [shard])
        copied = (
            self.data.parent
            / "data_artifacts/bronze_metadata/history_2026/news/export_checkpoint.json"
        )
        self.assertEqual(copied.read_text(), '{"rowid":5}')
        manifest = shard.with_suffix(".manifest.json")
        manifest.unlink()
        migrate(self.data)
        migrate(self.data, verify=True)
        self.assertEqual(json.loads(manifest.read_text())["rows"], 1)
        self.assertEqual(len(entries(self.root)), 1)
        shard.write_bytes(b"invalid")
        with self.assertRaises(ValueError):
            migrate(self.data, verify=True)

    def test_distinct_observations_and_cache_refresh(self):
        first = publish(self.capture("one", "invalid"))
        self.assertEqual(first.parent.name, "unknown-date")
        self.assertEqual(len(entries(self.root)), 1)
        second = publish(self.capture("two", "invalid"))
        self.assertNotEqual(first, second)
        self.assertEqual(len(entries(self.root)), 2)
        self.assertEqual(publish(self.capture("two", "invalid")), second)
        self.assertEqual(len(entries(self.root)), 2)

    def test_refuse_changed_capture_before_move(self):
        src = self.capture()
        old = self.data.parent / "data_artifacts/orc_migration/manifest.jsonl"
        old.parent.mkdir(parents=True)
        old.write_text(
            json.dumps(
                dict(target=src.relative_to(self.data.parent).as_posix(), target_sha256="wrong")
            )
        )
        with self.assertRaises(ValueError):
            migrate(self.data)
        self.assertTrue(src.is_file())
