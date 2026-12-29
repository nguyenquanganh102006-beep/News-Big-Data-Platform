"""Synthetic checks for immutable queue staging and crash recovery."""

from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq

from scripts.backfill import history_inventory, supplement_queue
from scripts.backfill.history_inventory import ARTICLE_LANGUAGES, prepare
from scripts.backfill.supplement_stage import stage


class SupplementStageTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "history"
        self.source = Path(tmp.name) / "source"
        self.root.mkdir()
        (self.source / "news").mkdir(parents=True)
        self.base = self.root / "local.sqlite"
        conn = sqlite3.connect(self.base)
        conn.execute("CREATE TABLE candidates(article_key TEXT PRIMARY KEY)")
        old = prepare(self.record("old"), "", datetime.now(timezone.utc))
        conn.execute("INSERT INTO candidates VALUES (?)", (old[7],))
        conn.commit()
        conn.close()

    def record(self, slug):
        return dict(
            source=next(iter(ARTICLE_LANGUAGES)),
            title=slug,
            link=f"https://vnexpress.net/{slug}-123445.html",
            content="Bản tin",
            pub_date="2025-11-12T01:02:03+07:00",
        )

    def save(self, name, rows):
        path = self.source / "news" / name
        table = pa.Table.from_pylist(rows)
        if path.suffix == ".orc":
            orc.write_table(table, path, compression="snappy")
        else:
            pq.write_table(table, path)
        return path

    def test_new_keys_only_across_waves(self):
        digest = self.base.read_bytes()
        self.save(
            "supplement_a.parquet",
            [
                self.record("old"),
                self.record("new"),
                self.record("new"),
                dict(self.record("bad"), title=""),
            ],
        )
        self.save("supplement_unfinished.tmp", [self.record("partial")])
        first = stage(self.root, self.source)
        self.assertEqual(first.name, "000001")
        delta = json.loads((first / "delta.json").read_bytes())
        self.assertEqual(delta["daily"], {"2025-11-11": 1})
        self.assertEqual(delta["duplicate_keys"], 2)
        self.assertEqual(delta["rejected"], {"missing_title": 1})
        path = first / "input/2025-11-11.parquet"
        self.assertEqual(sha256(path.read_bytes()).hexdigest(), delta["checksums"]["2025-11-11"])
        self.assertEqual(pq.read_table(path).to_pylist()[0]["title"], "new")
        self.assertIsNone(stage(self.root, self.source))
        self.save("supplement_b.parquet", [self.record("new"), self.record("another")])
        second = stage(self.root, self.source)
        self.assertEqual(second.name, "000002")
        self.assertEqual(json.loads((second / "delta.json").read_bytes())["unique_articles"], 1)
        self.assertEqual(sha256(path.read_bytes()).hexdigest(), delta["checksums"]["2025-11-11"])
        self.assertEqual(self.base.read_bytes(), digest)

    def test_crash_before_publication_is_resumable(self):
        self.save("supplement_a.orc", [self.record("new")])
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                stage(self.root, self.source)
        self.assertFalse((self.root / "supplement/000001").exists())
        path = stage(self.root, self.source)
        self.assertEqual(path.name, "000001")
        self.assertEqual(json.loads((path / "delta.json").read_bytes())["unique_articles"], 1)
        self.assertIsNone(stage(self.root, self.source))

    def test_orc_migration_does_not_requeue_frozen_files(self):
        original = self.save("supplement_a.parquet", [self.record("frozen")])
        first = stage(self.root, self.source)
        frozen = (first / "delta.json").read_bytes()
        migrated = self.save("supplement_a.orc", [self.record("frozen")])
        item = dict(
            source=original.as_posix(),
            target=migrated.as_posix(),
            source_sha256=sha256(original.read_bytes()).hexdigest(),
            target_sha256=sha256(migrated.read_bytes()).hexdigest(),
        )
        original.unlink()
        manifest = self.root / "migration.jsonl"
        with patch.object(history_inventory, "MIGRATION", manifest):
            with self.assertRaisesRegex(ValueError, "unverified"):
                stage(self.root, self.source)
            manifest.write_text(json.dumps(dict(item, source_sha256="incorrect")))
            with self.assertRaisesRegex(ValueError, "ledger"):
                stage(self.root, self.source)
            manifest.write_text(json.dumps(item))
            fresh = self.save("supplement_b.orc", [self.record("fresh")])
            second = stage(self.root, self.source)
            self.assertIsNone(stage(self.root, self.source))
        delta = json.loads((second / "delta.json").read_bytes())
        self.assertEqual(delta["input_rows"], 1)
        self.assertEqual((first / "delta.json").read_bytes(), frozen)
        day = second / "input/2025-11-11.parquet"
        self.assertEqual(pq.read_table(day)["input_path"].to_pylist(), [fresh.as_posix()])

    def test_paused_crawler_stops_after_final_scan(self):
        with (
            patch.object(supplement_queue, "QUEUE", self.root),
            patch.object(supplement_queue, "read", return_value={"status": "paused", "saved": 5}),
            patch.object(supplement_queue, "stage", return_value=None) as scan,
            patch.object(supplement_queue.time, "sleep", side_effect=AssertionError()),
        ):
            supplement_queue.run()
        scan.assert_called_once()
        self.assertEqual(json.loads((self.root / "queue.json").read_bytes())["state"], "paused")

    def test_daily_inventory_and_frozen_resume(self):
        self.base.unlink()
        self.save("first.orc", [self.record("new")])
        self.save("discovered.orc", [self.record("discovery")])
        (self.source / "supplement").mkdir()
        self.save("../supplement/queued.orc", [self.record("queued")])
        inventory_path = self.root / "inventory.json"
        with (
            patch.object(history_inventory, "OUT", self.root),
            patch.object(history_inventory, "ROOTS", [self.source]),
        ):
            history_inventory.main()
            inventory = json.loads(inventory_path.read_bytes())
            self.assertEqual(inventory["unique_articles"], 1)
            self.assertEqual(inventory["excluded"], {"discovery_only": 1})
            digest = sha256(json.dumps(inventory, sort_keys=True).encode()).hexdigest()
            (self.root / "status.json").write_text(json.dumps({"inventory_sha256": digest}))
            self.save("later.orc", [self.record("later")])
            with patch.object(history_inventory, "atomic", side_effect=AssertionError()):
                history_inventory.main()
            self.assertEqual(json.loads(inventory_path.read_bytes()), inventory)
