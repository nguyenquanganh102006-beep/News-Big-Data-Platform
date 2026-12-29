"""An ORC relocation must not change the queue or the baseline inventory."""

import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq

from news_platform.common.bronze_layout import publish
from scripts.backfill import history_inventory as inventory
from scripts.backfill.supplement_stage import stage


class PartitionedHistoryTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.bronze = Path(tmp.name).resolve() / "data/bronze"
        self.queue = self.bronze / "supplement/history_2026"
        self.out = self.bronze.parent.parent / "out"
        self.source = next(iter(inventory.ARTICLE_LANGUAGES))
        for target, value in [
            ("ROOTS", [self.bronze]),
            ("OUT", self.out),
        ]:
            override = patch.object(inventory, target, value)
            override.start()
            self.addCleanup(override.stop)

    def publish(self, path, slug):
        row = {
            "title": slug,
            "link": f"https://vnexpress.net/{slug}-124455.html",
            "pub_date": "2025-11-12T01:02:03Z",
        }
        path.parent.mkdir(parents=True, exist_ok=True)
        orc.write_table(pa.Table.from_pylist([row]), path)
        return publish(path)

    def test_moved_ledger_keeps_source_and_does_not_create_another_wave(self):
        baseline = self.bronze / self.source / "article.orc"
        self.publish(baseline, "baseline")
        self.publish(self.bronze / self.source / "discovered.orc", "discovered")
        extra = self.queue / self.source / "supplement_first.orc"
        self.publish(extra, "extra")
        inventory.main()
        info = json.loads((self.out / "inventory.json").read_bytes())
        self.assertEqual(info["files"], 2)
        self.assertEqual(info["excluded"], {"discovery_only": 1})
        daily = pq.read_table(self.out / "input/2025-11-12.parquet")
        self.assertEqual(daily["input_path"].to_pylist(), [baseline.as_posix()])
        wave = stage(self.out, self.queue)
        self.assertEqual(wave.name, "000001")
        db = sqlite3.connect(self.out / "supplement/queue.sqlite")
        try:
            self.assertEqual(db.execute("SELECT path FROM files").fetchall(), [(extra.as_posix(),)])
        finally:
            db.close()
        self.assertIsNone(stage(self.out, self.queue))

    def test_verify_migrated_bytes_before_using_them(self):
        target = self.publish(self.bronze / self.source / "file.orc", "news")
        target.write_bytes(b"broken")
        captures = inventory.bronze_captures(self.bronze)
        self.assertEqual(len(captures), 1)
        with self.assertRaisesRegex(ValueError, "checksum"):
            inventory.read(captures[0])

    def test_capture_published_during_inventory_is_not_counted_twice(self):
        path = self.bronze / self.source / "latest.orc"
        path.parent.mkdir(exist_ok=True, parents=True)
        orc.write_table(pa.table({"title": ["new"]}), path)
        read_index = inventory.entries

        def publish_before_index_read(root):
            publish(path)
            return read_index(root)

        with patch.object(inventory, "entries", side_effect=publish_before_index_read):
            captures = inventory.bronze_captures(self.bronze)
        self.assertEqual([item.original for item in captures], [path])
        self.assertTrue(captures[0].physical.is_file())

    def test_migration_chain_matches_original_parquet_ledger(self):
        original = self.queue / self.source / "supplement_first.orc"
        self.publish(original, "extra")
        captures = inventory.bronze_captures(self.queue, supplement=True)
        old = original.with_suffix(".parquet").as_posix()
        item = dict(
            source=old,
            target=original.as_posix(),
            source_sha256="original-digest",
            target_sha256=captures[0].digest,
        )
        manifest = self.bronze / "migration.jsonl"
        ledger = {old: "original-digest"}
        with patch.object(inventory, "MIGRATION", manifest):
            manifest.write_text(json.dumps(item))
            self.assertEqual(
                inventory.current_sources(ledger, captures),
                {original.as_posix(): captures[0].digest},
            )
            manifest.write_text(json.dumps(dict(item, target_sha256="changed")))
            with self.assertRaisesRegex(ValueError, "manifest"):
                inventory.current_sources(ledger, captures)
