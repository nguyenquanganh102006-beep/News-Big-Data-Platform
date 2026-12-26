from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch, Mock
from uuid import uuid4

import polars as pl

from a2.config import BOOTSTRAP
from a2.producer import publish_bronze
from a2.runtime import Runtime
from a2.state import State
from dashboard.data import read_database
from test_a2 import record


class IncrementalTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for name, target in [("a2.runtime.HOME", self.root), ("a2.runtime.STATUS", self.root / "status.json"),
                             ("a2.publish.DATA_ARTIFACTS_DIR", self.root), ("a2.producer.bronze_snapshots", {})]:
            p = patch(name, return_value=target) if isinstance(target, dict) else patch(name, target)
            p.start()
            self.addCleanup(p.stop)
        name = "a2test-" + uuid4().hex
        self.settings = dict(run_id=name, topic=name, group=name, layout=2, semantic_model=None, history=True,
                             bronze=self.root / "bronze", silver=self.root / "silver",
                             state=self.root / "journal.duckdb", stream=self.root / "provisional.duckdb",
                             canonical=self.root / "canonical.duckdb", outbox=self.root / "outbox.json")

    def start(self):
        r = Runtime.__new__(Runtime)
        r.settings, r.state = self.settings, State(self.settings["state"])
        self.addCleanup(r.state.close)
        r.annotations, r.enrich, r.stats = {}, False, {}
        r.batch_seconds, r.last_batch = 900, time.monotonic()
        r.version = "test"
        return r

    def snapshot(self):
        m = json.loads((self.root / "dashboard_current.json").read_text())
        return read_database(self.root / m["path"] / "gold" / "merged.duckdb", lightweight=True)

    def test_delta_replay_recovery_and_reconciliation(self):
        r = self.start()
        with patch.object(State, "frame", side_effect=AssertionError("full history read")), \
             patch("a2.windows.history_duplicates", side_effect=AssertionError("stream dedup")):
            r.state.ingest([record()])
            r.materialize(False)
        self.assertEqual(len(self.snapshot()["events"]), 1)
        r.materialize(True)
        other = record(1, link="https://tuoitre.vn/other.htm", pub_date="2026-11-17T02:00:00Z")
        r.state.ingest([other])
        with patch("a2.runtime.publish_live", side_effect=OSError("power failure")), self.assertRaises(OSError):
            r.materialize(False)
        self.assertEqual(len(self.snapshot()["articles"]), 1)
        r.state.close()
        r = self.start()
        self.assertEqual(r.state.ingest([other])["replayed"], 1)
        r.materialize(False)
        shot = self.snapshot()
        self.assertEqual(len(shot["articles"]), 2)
        self.assertEqual(len(shot["events"]), 1)
        self.assertEqual(shot["events"].total_fatalities.sum(), 2)
        final = r.materialize(True)
        self.assertEqual(final["pipeline_counts"]["content_dedup"]["duplicates"], 1)
        self.assertEqual(len(self.snapshot()["articles"]), 1)
        self.assertIsNone(r.materialize(True))

    def test_hard_windows_and_unchanged_history(self):
        r = self.start()
        r.state.ingest([record()])
        r.materialize(True)
        old = next((self.root / "silver" / "batch").glob("*.parquet"))
        stamp = old.stat().st_mtime_ns
        r.state.ingest([record(1, link="https://tuoitre.vn/2.htm", pub_date="2026-11-21T01:00:00Z"),
                        record(2, link="https://tuoitre.vn/3.htm", pub_date="2026-11-21T05:00:01Z")])
        r.materialize(False)
        self.assertEqual(len(self.snapshot()["events"]), 3)
        r.materialize(True)
        self.assertEqual(len(self.snapshot()["events"]), 2)
        self.assertEqual(stamp, old.stat().st_mtime_ns)
        self.assertEqual(len(pl.read_parquet(old)), 1)

    def test_current_window_reuses_extraction_and_recovers_batch(self):
        now = datetime.now(timezone.utc) - timedelta(minutes=1)
        r = self.start()
        r.state.ingest([record(pub_date=now.isoformat())])
        r.materialize(False)
        with patch("a2.processing.classify_article", side_effect=AssertionError("reclassification")), \
             patch("a2.runtime.reset_overlay", side_effect=OSError("interrupted")), self.assertRaises(OSError):
            r.materialize(True)
        r.state.close()
        r = self.start()
        self.assertEqual(r.materialize(False)["batch_revision"], 1)
        self.assertEqual(r.state.db.execute("SELECT batch_dirty, late FROM processing_state").fetchone(), (False, False))
        self.assertEqual(len(self.snapshot()["events"]), 1)

    def test_batch_rejects_72_hours_plus_one_second(self):
        r = self.start()
        r.state.ingest([record(), record(1, link="https://tuoitre.vn/later.htm", pub_date="2026-11-20T01:00:01Z")])
        r.materialize(True)
        self.assertEqual(len(self.snapshot()["events"]), 2)

    def test_date_move_and_withdrawal(self):
        r = self.start()
        r.state.ingest([record()])
        r.materialize(True)
        r.state.ingest([record(1, title="Giá vàng hôm nay", description="Thị trường vàng", pub_date="2026-11-22T08:00:00Z")])
        r.materialize(True)
        self.assertEqual(len(self.snapshot()["events"]), 0)
        for branch in ("batch", "stream"):
            self.assertEqual(pl.read_parquet(self.root / "silver" / branch / "2026-11-17.parquet").height, 0)

    def bronze(self, index, **changes):
        folder = self.root / "bronze/history_2026/tuoitre.vn"
        folder.mkdir(parents=True, exist_ok=True)
        pl.DataFrame([json.loads(record(**changes).value)["article"]]).write_parquet(folder / f"{index}.parquet")

    def test_producer_skips_repeat_snapshots(self):
        self.bronze(1, content="body")
        self.bronze(2)
        self.bronze(3, title="Correction")
        with patch("a2.producer.producer", return_value=Mock()):
            self.assertEqual(publish_bronze(self.settings)["messages"], 2)
            self.assertEqual(publish_bronze(self.settings)["messages"], 0)

    @unittest.skipUnless(os.getenv("A2_TEST_KAFKA") == "1" and BOOTSTRAP.endswith(":39092"), "isolated broker only")
    def test_real_kafka_restart(self):
        self.bronze(1)
        with patch("a2.runtime.review_annotations", return_value={}):
            for expected in [1, 0]:
                r = Runtime(self.settings, enrich=False)
                try:
                    self.assertEqual(r.outbox()["messages"], expected)
                    summary = r.drain(True)
                    self.assertEqual(summary["kafka_committed"], 1)
                    self.assertEqual(summary["consumed"]["received"], expected)
                    self.assertEqual(len(self.snapshot()["events"]), 1)
                finally:
                    r.close()
