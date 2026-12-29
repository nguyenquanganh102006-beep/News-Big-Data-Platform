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
import pyarrow.parquet as pq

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
        pq.write_table(pa.Table.from_pylist(rows), self.source / "news" / name)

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
        self.save("supplement_a.parquet", [self.record("new")])
        with patch.object(Path, "rename", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                stage(self.root, self.source)
        self.assertFalse((self.root / "supplement/000001").exists())
        path = stage(self.root, self.source)
        self.assertEqual(path.name, "000001")
        self.assertEqual(json.loads((path / "delta.json").read_bytes())["unique_articles"], 1)
        self.assertIsNone(stage(self.root, self.source))
