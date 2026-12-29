from datetime import date, datetime, timedelta, timezone
from unittest import TestCase
from unittest.mock import Mock, patch

from news_platform.batch.schedule import backfill, tick


class SchedulerTests(TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 15, 12, tzinfo=timezone.utc)
        self.store = Mock()
        self.store.db.catalog.aggregate.return_value = []
        self.store.db.head.find_one.return_value = {"revision": 41}
        self.checkpoint = {}
        checkpoints = self.store.db.batch_schedule
        checkpoints.find_one.side_effect = lambda _: dict(self.checkpoint)

        def update(query, changes, **kwargs):
            if "$setOnInsert" in changes and not self.checkpoint:
                self.checkpoint.update(changes["$setOnInsert"])
            if "$set" in changes:
                self.assertEqual(query["next"], self.checkpoint["next"])
                self.checkpoint.update(changes["$set"])
            return Mock(matched_count=1)

        checkpoints.update_one.side_effect = update
        self.days = {"2026-12-14": [("path", {"sha256": "hash"})]}
        self.storage = Mock()
        self.storage.manifests.side_effect = lambda layer, day: self.days.get(day, [])
        worker = patch("news_platform.batch.schedule.run_window", return_value=42)
        self.run_window = worker.start()
        self.addCleanup(worker.stop)
        version = patch("news_platform.batch.schedule.version", return_value="v1")
        version.start()
        self.addCleanup(version.stop)

    def test_late_day_and_dependent_partitions_resume_after_crash(self):
        self.store.db.catalog.aggregate.return_value = [{"_id": "2026-12-04"}]
        self.days["2026-12-04"] = [("late", {"sha256": "one"})]
        self.days["2026-12-07"] = [("dependent", {"sha256": "two"})]
        self.run_window.side_effect = [41, OSError("crash"), 41, 42, 43]
        with self.assertRaises(OSError):
            tick(self.store, self.storage, self.now)
        self.store.db.catalog.aggregate.return_value = []
        result = tick(self.store, self.storage, self.now)
        self.assertEqual([r["revision"] for r in result["backfilled"]], [41, 42])
        self.assertEqual(self.checkpoint["pending_days"], [])
        self.assertEqual(result["revision"], 43)
        dependent = self.run_window.call_args_list[-2].args[1]
        self.assertTrue(dependent.revisit)
        self.assertEqual(dependent.dependencies, [("late", "one")])
        self.assertTrue(self.run_window.call_args.args[1].revisit)

    def test_daily_clock_is_independent_of_72h_window(self):
        result = tick(self.store, self.storage, self.now, enrich=False)
        self.assertEqual(result["next"], "2026-12-16T00:00:00+00:00")
        self.assertEqual(result["revision"], 42)
        _, frozen, window = self.run_window.call_args.args
        self.assertEqual(frozen.watermark, 41)
        self.assertEqual(window.end - window.start, timedelta(hours=72))
        self.assertEqual(window.start - window.context, timedelta(days=1))
        self.assertFalse(self.run_window.call_args.kwargs["enrich"])
        self.days["2026-12-14"].append(("late", {"sha256": "b"}))
        self.assertEqual(len(frozen.manifests("bronze", "2026-12-14")), 1)
        self.assertEqual(
            tick(self.store, self.storage, self.now, enrich=False)["status"], "waiting"
        )
        self.assertEqual(
            tick(self.store, self.storage, self.now + timedelta(days=1), enrich=False)["status"],
            "committed",
        )
        self.assertEqual(
            tick(self.store, self.storage, self.now + timedelta(days=2), enrich=False)["status"],
            "unchanged",
        )
        self.assertEqual(self.run_window.call_count, 2)

    def test_failed_work_does_not_advance_and_outage_replays_in_order(self):
        self.run_window.side_effect = [OSError("offline"), 43]
        with self.assertRaises(OSError):
            tick(self.store, self.storage, self.now)
        self.assertEqual(self.checkpoint["next"], "2026-12-15T00:00:00+00:00")
        later = self.now + timedelta(days=6)
        self.assertEqual(tick(self.store, self.storage, later)["revision"], 43)
        self.assertEqual(
            tick(self.store, self.storage, later)["cutoff"], "2026-12-16T00:00:00+00:00"
        )

    def test_no_work_for_context_only_or_future_articles(self):
        self.days["2026-12-11"] = self.days.pop("2026-12-14")
        self.days["2026-12-15"] = [("future", {"sha256": "c"})]
        self.assertEqual(tick(self.store, self.storage, self.now)["status"], "unchanged")
        self.run_window.assert_not_called()

    def test_old_batch_contract_makes_unchanged_bronze_dirty(self):
        with patch("news_platform.batch.schedule.BATCH_CONTRACT", "phase7-batch-v3"):
            tick(self.store, self.storage, self.now)
        self.run_window.reset_mock()
        self.assertEqual(
            tick(self.store, self.storage, self.now + timedelta(days=1))["status"], "committed"
        )
        self.run_window.assert_called_once()

    def test_backfill_uses_daily_partitions_and_never_moves_live_clock(self):
        self.days["2026-12-13"] = [("earlier", {"sha256": "x"})]
        start, end = date(2026, 12, 12), date(2026, 12, 15)
        rows = list(backfill(self.store, self.storage, start, end, enrich=False))
        self.assertEqual([r["day"] for r in rows], ["2026-12-13", "2026-12-14"])
        _, frozen, window = self.run_window.call_args.args
        self.assertEqual(window.end - window.start, timedelta(days=1))
        self.assertEqual(window.context.date(), date(2026, 12, 13))
        self.assertEqual(set(frozen.by_day), {"2026-12-13", "2026-12-14"})
        self.assertEqual(self.checkpoint, {})
        with self.assertRaises(ValueError):
            list(backfill(self.store, self.storage, end, start))
