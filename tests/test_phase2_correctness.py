"""Check content equivalence independently from generated event IDs."""
import unittest

import duckdb
import polars as pl

from scripts.phase2_correctness import audit
from test_a2 import record
import test_a2_incremental


class OutputAudit(unittest.TestCase):
    def setUp(self):
        fixture = test_a2_incremental.IncrementalTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        runtime = fixture.start()
        self.settings = runtime.settings
        runtime.state.ingest([record(), record(1, link="https://tuoitre.vn/copy.htm")])
        runtime.materialize(True)
        runtime.state.close()
        self.baseline = audit(self.settings)
        self.assertTrue(self.baseline["valid"], self.baseline["checks"])
        self.assertEqual(self.baseline["counts"]["events"], 1)

    def test_generated_id_ignored_but_casualties_checked(self):
        with duckdb.connect(str(self.settings["canonical"])) as db:
            db.execute("UPDATE canonical_events SET event_id='renamed', updated_at=now()")
            db.execute("UPDATE canonical_event_articles SET event_id='renamed'")
        self.assertEqual(audit(self.settings), self.baseline)
        with duckdb.connect(str(self.settings["canonical"])) as db:
            db.execute("UPDATE canonical_events SET total_fatalities=1000")
        changed = audit(self.settings)
        self.assertNotEqual(changed["sha256"], self.baseline["sha256"])
        self.assertEqual(changed["digests"]["membership"], self.baseline["digests"]["membership"])

    def test_corrupt_duplicate_link(self):
        path = next((self.settings["silver"] / "batch").glob("*.parquet"))
        frame = pl.read_parquet(path)
        frame.with_columns(pl.lit("bad_key").alias("duplicate_of_article_key")).write_parquet(path)
        changed = audit(self.settings)
        self.assertFalse(changed["valid"])
        self.assertNotEqual(changed["digests"]["dedup"], self.baseline["digests"]["dedup"])
        self.assertEqual(changed["digests"]["filtering"], self.baseline["digests"]["filtering"])
