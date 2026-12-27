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
from a2.producer import publish_bronze, producer
from a2.gold import apply_gold, reconcile_decision
from a2.windows import batch_changes
from a2.serving import published_accidents
from events.repository import EventRepository
from a2.runtime import Runtime
from a2.config import BATCH_SECONDS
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
        r.batch_seconds, r.last_batch = BATCH_SECONDS, time.monotonic()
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

    def test_reverse_date_correction_and_no_republication(self):
        r = self.start()
        r.state.ingest([record()])
        r.materialize(True)
        r.state.ingest([record(1, pub_date="2026-11-16T00:00:00Z")])
        r.materialize(True)
        for branch in ("stream", "batch"):
            folder = self.root / "silver" / branch
            self.assertEqual(pl.read_parquet(folder/"2026-11-17.parquet").height, 0)
            self.assertEqual(pl.read_parquet(folder/"2026-11-16.parquet").height, 1)
        pointer = self.root/"dashboard_current.json"
        previous = pointer.read_bytes()
        r.state.mark("published_revision", -1)
        r.materialize(False)
        self.assertEqual(pointer.read_bytes(), previous)

    def test_non_accident_reuses_closed_gold(self):
        r = self.start()
        r.state.ingest([record()])
        m = r.materialize(True)
        r.state.ingest([record(1, title="Giá vàng", description="Giá tăng", link="https://tuoitre.vn/gold.htm")])
        with patch("a2.serving.shutil.copyfile", side_effect=AssertionError("copied unchanged DB")):
            n = r.materialize(True)
        self.assertEqual(m["gold_token"], n["gold_token"])
        self.assertEqual(n["articles"], 2)
        self.assertEqual(len(self.snapshot()["articles"]), 1)

    def test_daily_schedule_and_immediate_stream(self):
        from inspect import signature
        from a2.config import CRAWL_SECONDS, SCAN_SECONDS, STREAM_HOURS, BATCH_HOURS
        self.assertEqual(signature(Runtime).parameters["batch_seconds"].default, 86_400)
        self.assertEqual((CRAWL_SECONDS, SCAN_SECONDS, STREAM_HOURS, BATCH_HOURS), (300, 5, 4, 72))
        r = self.start()
        r.last_batch = 0
        r.state.ingest([record()])
        with patch("a2.runtime.time") as clock, patch("a2.runtime.batch_changes", wraps=batch_changes) as batch:
            clock.monotonic.return_value = 900
            self.assertEqual(r.materialize()["pipeline_counts"]["gold"]["articles"], 1)
            clock.monotonic.return_value = 86_399
            self.assertIsNone(r.materialize())
            batch.assert_not_called()
            clock.monotonic.return_value = 86_400
            self.assertEqual(r.materialize()["batch_revision"], 1)
            clock.monotonic.return_value = 172_801
            self.assertIsNone(r.materialize())
            batch.assert_called_once()

    def test_exact_boundaries_are_candidates(self):
        observed = set()
        original = EventRepository.find_candidates

        def trace(repo, article, config, members):
            rows = original(repo, article, config, members)
            for candidate in rows:
                delta = (article["published_at"] - candidate["anchor_published_at"]).total_seconds()
                observed.add((config.followup_radius_hours, delta))
                self.assertTrue(0 <= delta <= config.radius_hours * 3600)
            return rows

        r = self.start()
        r.state.ingest([record(), record(1, link="https://tuoitre.vn/4.htm", pub_date="2026-11-17T05:00:00Z"),
                        record(2, link="https://tuoitre.vn/72.htm", pub_date="2026-11-20T01:00:00Z")])
        with patch.object(EventRepository, "find_candidates", trace):
            r.materialize(True)
        self.assertIn((4, 14400), observed)
        self.assertIn((72, 259200), observed)

    def test_conflicting_shared_link_does_not_override_service(self):
        for decision in [dict(decision="new_event", reasons=["conflicting_incident_evidence"]),
                         dict(decision="new_event", reasons=["no_candidates"]),
                         dict(decision="matched", event_id="other", reasons=[])]:
            result = reconcile_decision(decision, {"canonical"})
            self.assertEqual(result["decision"], "needs_review")
            self.assertIsNone(result["event_id"])

    def test_shared_link_outside_canonical_window_requires_review(self):
        # The same URL was corrected in the provisional store. Its canonical
        # event is older than 4h and cannot authorize a match via that URL.
        r = self.start()
        r.state.ingest([record()])
        r.materialize(True)
        first = pl.read_parquet(self.root / "silver/stream/2026-11-17.parquet")
        r.state.ingest([record(1, link="https://tuoitre.vn/update.htm", pub_date="2026-11-17T07:00:00Z")])
        from a2.windows import silver_rows
        start = datetime(2026, 11, 17, tzinfo=timezone.utc)
        second = silver_rows(r, start, start + timedelta(days=1), "stream")
        recent = first.with_columns(pl.lit("2026-11-17T06:00:00+00:00").alias("pub_date"),
                                    pl.lit(start + timedelta(hours=6)).alias("published_at"))
        provisional = apply_gold(self.settings["stream"], pl.concat([recent, second], how="diagonal_relaxed"),
                                 4, self.settings, provisional=True)
        self.assertEqual(provisional["event_articles"], 2)
        self.assertEqual(provisional["accident_events"], 1)
        merged = apply_gold(self.root/"merged.duckdb", second, 4, self.settings, overlay=True)
        self.assertEqual(merged["event_articles"], 1)
        self.assertEqual(merged["pending_reviews"], 1)

    def test_late_cross_midnight_and_replay(self):
        r = self.start()
        r.state.ingest([record()])
        r.materialize(True)
        r.state.ingest([record(1, link="https://tuoitre.vn/earlier.htm", pub_date="2026-11-16T23:10:00Z")])
        r.materialize(True)
        self.assertEqual(len(self.snapshot()["articles"]), 1)
        self.assertEqual(len(self.snapshot()["events"]), 1)
        self.assertEqual(r.state.db.execute("SELECT count(*) FROM processing_state WHERE late").fetchone()[0], 2)
        with patch("a2.serving.shutil.copyfile", side_effect=AssertionError("redundant snapshot")):
            r.state.ingest([record()])
            self.assertIsNone(r.materialize(True))

    def test_sliding_cutoff_preserves_duplicate_and_history(self):
        r = self.start()
        base = datetime(2026, 11, 17, 1, tzinfo=timezone.utc)
        r.state.ingest([record(), record(1, link="https://tuoitre.vn/copy.htm",
                                         pub_date=(base + timedelta(hours=2)).isoformat())])
        with patch("a2.runtime.batch_changes", lambda run: batch_changes(run, base + timedelta(hours=71))):
            r.materialize(True)
        r.state.ingest([record(2, link="https://tuoitre.vn/news.htm", title="Thời tiết",
                               description="Dự báo", pub_date=(base + timedelta(hours=70)).isoformat())])
        with patch("a2.runtime.batch_changes", lambda run: batch_changes(run, base + timedelta(hours=73))):
            result = r.materialize(True)
        self.assertEqual(result["pipeline_counts"]["content_dedup"]["duplicates"], 1)
        self.assertEqual(len(self.snapshot()["articles"]), 1)
        rows, _ = published_accidents(self.root / result["path"])
        self.assertEqual(rows.height, 1)

    def test_content_change_replaces_article_and_aggregation(self):
        r = self.start()
        r.state.ingest([record()])
        r.materialize(True)
        r.state.ingest([record(1, title="Xe tải va chạm xe máy tại Hà Nội, 3 người tử vong")])
        r.materialize(False)
        self.assertEqual(self.snapshot()["events"].total_fatalities.sum(), 3)
        r.materialize(True)
        self.assertEqual(len(self.snapshot()["articles"]), 1)
        self.assertEqual(self.snapshot()["events"].total_fatalities.sum(), 3)

    @unittest.skipUnless(os.getenv("A2_TEST_KAFKA") == "1" and BOOTSTRAP == "127.0.0.1:39092", "isolated broker only")
    def test_real_kafka_arrival_during_batch(self):
        self.settings["artifacts"] = self.root
        self.bronze(1)
        r = Runtime(self.settings, enrich=False)
        self.addCleanup(r.close)
        r.outbox()
        client = producer()
        self.addCleanup(client.close)

        def slow(run):
            self.assertEqual(run.consumer.committed(run.tp), 1)
            self.assertEqual(len(self.snapshot()["events"]), 1)
            value = json.loads(record(1, link="https://tuoitre.vn/during.htm").value)
            client.send(self.settings["topic"], value=value).get(timeout=30)
            time.sleep(.15)
            return batch_changes(run)

        with patch("a2.runtime.batch_changes", slow):
            for _ in range(10):
                r.last_batch = time.monotonic() - BATCH_SECONDS - 1
                r.live_tick()
                if r.last_ack:
                    break
        metrics = json.loads(r.metrics.path.read_text())
        self.assertEqual(metrics["kafka_lag"], 1)
        self.assertGreaterEqual(metrics["stream_blocked_ms"], 150)
        for _ in range(10):
            r.live_tick()
            if r.last_ack == 2:
                break
        self.assertEqual(r.last_ack, 2)
        self.assertEqual(len(self.snapshot()["articles"]), 2)
        self.assertEqual(json.loads(r.metrics.path.read_text())["kafka_lag"], 0)
        after = json.loads(r.metrics.path.read_text())
        self.assertGreaterEqual(after["max_batch_wait_ms"], 150)
        print("Kafka during batch, blocked ms:", metrics["stream_blocked_ms"], "wait:", after["max_batch_wait_ms"])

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
