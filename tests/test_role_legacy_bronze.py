import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from legacy_bronze import audit, Capture
from preprocessors import run


class LegacyBronze(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.output = root / "new-parent" / "capture"
        config = patch.multiple(run, DATA_DIR=root, DATA_ARTIFACTS_DIR=root / "artifacts",
                                RSS_SOURCES={"news": {}})
        config.start()
        self.addCleanup(config.stop)
        current = root / "bronze/news"
        history = root / "bronze/bronze/news"
        current.mkdir(parents=True)
        history.mkdir(parents=True)
        self.original = history / "history_1_2.parquet"
        pl.DataFrame({"link": ["a", "b"], "title": ["Hà Nội", None],
                      "pub_date": ["2026-12-01T00:00:00Z", "2026-01-01T00:00:00Z"],
                      "tags": [["x", "y"], []]}).write_parquet(self.original)
        pl.DataFrame({"link": ["a"], "title": ["updated"]}).write_parquet(current / "20261219_190000.parquet")
        self.current = current

    def test_replay_and_resume(self):
        before = self.original.read_bytes()
        report = audit(self.output, limit=2)
        self.assertEqual(report["messages"], 3)
        self.assertEqual(report["history_snapshots"], 1)
        self.assertEqual(report["skipped_on_resume"], 2)
        reader = Capture(self.output, None, 2)
        reader.blocks = report["blocks"]
        articles = [json.loads(item)["article"] for item in reader.replay()]
        self.assertEqual([a["title"] for a in articles], ["Hà Nội", None, "updated"])
        self.assertEqual(articles[0]["tags"], ["x", "y"])
        self.assertEqual(before, self.original.read_bytes())
        with self.assertRaises(FileExistsError):
            audit(self.output)
        part = next(self.output.rglob("*.parquet"))
        part.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "checksum"):
            list(reader.replay())

    def test_conflict(self):
        pl.DataFrame({"title": ["conflict"]}).write_parquet(self.current / self.original.name)
        with self.assertRaisesRegex(ValueError, "Conflicting Bronze"):
            audit(self.output)
