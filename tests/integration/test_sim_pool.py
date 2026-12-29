from datetime import datetime, timedelta, timezone
from pathlib import Path
import os
import unittest
from unittest.mock import patch
import polars as pl
from polars.testing import assert_frame_equal
from news_platform.batch.pipeline import BatchWindow, process_window
from scripts.simulation.sim_pool import simulation_workers
from scripts.simulation.sim_variants import variants


class SimulationPoolTests(unittest.TestCase):
    def test_refuse_live(self):
        with patch.dict(os.environ, PHASE7_MONGO_DB="phase7_live", PHASE7_HDFS_ROOT="/a2_live"):
            with self.assertRaises(RuntimeError), simulation_workers():
                pass

    @patch.dict(os.environ, PHASE7_MONGO_DB="phase7_sim124", PHASE7_HDFS_ROOT="/a2_sim124")
    def test_same_silver(self):
        from news_platform.common import processing

        original = processing.classify_rows
        day = datetime(2025, 2, 7, tzinfo=timezone.utc)
        if Path("/sim/2025-02-07.parquet").exists():
            frame = pl.read_parquet(["/sim/2025-02-06.parquet", "/sim/2025-02-07.parquet"])
        else:
            rows = [
                next(variants(dict(source=source, article_key=str(i))))
                for i, source in enumerate(["vnexpress", "1011now.com"] * 7)
            ]
            frame = pl.DataFrame(rows).with_columns(pl.lit(day.isoformat()).alias("pub_date"))
        frame = frame.with_columns(pl.col("article_key").alias("input_fingerprint"))
        window = BatchWindow(day, day + timedelta(days=1), day - timedelta(days=1))

        def run(cache):
            return process_window(frame, window, Path("."), enrich=False, cached=cache)

        expected = run({})
        cache = {r["article_key"]: r for r in expected.to_dicts()[::2]}
        with simulation_workers():
            for cached in ({}, cache):
                result = run(cached)
                assert_frame_equal(expected, result, check_exact=True)
                print("Identical Silver", result.shape, "cached", len(cached))
        self.assertIs(original, processing.classify_rows)
