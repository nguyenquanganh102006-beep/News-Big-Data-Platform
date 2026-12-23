import json
from pathlib import Path
import sys
import tempfile
import unittest

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from bronze_inventory import audit, Capture


class Inventory(unittest.TestCase):
    def test_unregistered_paths_and_overlapping_articles(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "bronze"
            target = Path(tmp) / "replay"
            for name in ("english/rss/run/site.parquet", "history_2026/news/news.parquet",
                         "history_2026/news/body_accidents_01.parquet", "legacy/history_01_02.parquet"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                pl.DataFrame({"title": ["Đà Nẵng", "A"], "link": ["a", "b"],
                              "pub_date": [None, "2026-03-03T00:00:00+07:00"]}).write_parquet(path)
            pl.DataFrame(schema={"title": pl.String}).write_parquet(root / "empty.parquet")
            report = audit(root, target, limit=3)
            self.assertEqual((report["files"], report["rows"], report["blocks"]), (5, 8, 3))
            self.assertEqual(report["groups"]["history_2026/body"]["rows"], 2)
            self.assertEqual(report["groups"]["other_bronze"]["empty_files"], 1)
            reader = Capture(target, None, 3)
            reader.blocks = 3
            self.assertEqual([json.loads(row)["article"]["title"] for row in reader.replay()], ["Đà Nẵng", "A"]*4)
            with self.assertRaises(ValueError):
                audit(root, root / "bad")
