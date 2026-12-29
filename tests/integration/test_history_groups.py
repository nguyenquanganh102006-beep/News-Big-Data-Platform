from datetime import date, timedelta
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, MagicMock
from tempfile import TemporaryDirectory

import polars as pl

from scripts.backfill.history_groups import HistoryRequests, grouped_execute, install_sparse


class GroupTests(TestCase):
    def test_only_pipeline_gets_long_read_timeout(self):
        client = Mock()
        scoped = HistoryRequests(client)
        scoped.get("http://analytics/analytics/pipeline", timeout=120)
        client.get.assert_called_once_with("http://analytics/analytics/pipeline", timeout=(15, 600))
        scoped.get("http://analytics/health", timeout=15)
        client.get.assert_called_with("http://analytics/health", timeout=15)
        self.assertIs(scoped.Timeout, client.Timeout)
        self.assertIs(scoped.ConnectionError, client.ConnectionError)

    def test_speed_excludes_partial_first_group_and_revisits(self):
        from scripts.backfill.history_monitor import checkpoint_speed

        old = dict(checkpoint=True, revision=1, catalog=500)
        self.assertFalse(checkpoint_speed(old, {}, 10))
        first = dict(checkpoint=True, revision=2, catalog=700)
        first.update(checkpoint_speed(first, old, 30))
        self.assertIsNone(first.get("recent_rate"))
        first.update(checkpoint_speed(first, first, 60))
        second = dict(checkpoint=True, revision=3, catalog=3700)
        second.update(checkpoint_speed(second, first, 90))
        self.assertEqual(second["recent_rate"], 50)
        self.assertIsNone(checkpoint_speed(dict(second, revision=4), second, 120)["recent_rate"])

    def test_restart_and_boundary(self):
        days = [date(2025, 1, 1) + timedelta(days=n) for n in range(66)]
        inv = dict(daily={d.isoformat(): 1 for d in days}, unique_articles=66)
        runner = Mock()
        runner.DAY = timedelta(days=1)
        runner.plan = lambda ds: [("all", d, False) for d in sorted(ds)]
        runner.publish = lambda storage, path, key, count: ({key}, "hash", "name")
        runner.backfill = lambda store, storage, day, end, enrich: [
            {"revision": 1 + days.index(day)}
        ]
        runner.confirm.return_value = {}
        state = dict(completed={}, verified=[], revision=0)
        db = Mock()
        db.head.find_one.return_value = {"revision": 0}
        runner.check_api.side_effect = [TimeoutError(), (64, {}), (66, {})]
        with TemporaryDirectory() as folder:
            from pathlib import Path

            args = (runner, Path(folder), state, db, None, inv, state.update)
            with self.assertRaises(TimeoutError):
                grouped_execute(*args)
            self.assertFalse(state["verified"])
            db.head.find_one.return_value = {"revision": 64}
            grouped_execute(*args)
        self.assertEqual(len(set(state["verified"])), 66)
        self.assertEqual(state["state"], "complete")
        self.assertEqual([c.args[1] for c in runner.check_api.call_args_list], [64, 64, 66])

    def test_guard(self):
        class Store:
            def __init__(self):
                self.db = MagicMock()
                self.db.__getitem__.side_effect = lambda key: getattr(self.db, key)
                self.db.head.find_one.return_value = {"revision": 10}
                self.db.catalog.find.return_value = []
                self.db.extracted.find.return_value = []

            def _transaction(self, read):
                return read(None)

            def snapshot(self, **kw):
                return "full"

        batch = SimpleNamespace(process_window=lambda frame: frame)
        install_sparse(batch, Store)
        s = Store()
        s.db.articles.find_one.return_value = None
        frame = pl.DataFrame({"article_key": ["a"], "accident_label": ["not_accident"]})
        batch.process_window(frame)
        self.assertEqual(s.snapshot(input_keys=["a"])[0], 10)
        s.db.articles.find_one.return_value = {"_id": "a"}
        self.assertEqual(s.snapshot(input_keys=["a"]), "full")
        s.db.articles.find_one.return_value = None
        batch.process_window(frame.with_columns(pl.lit("accident").alias("accident_label")))
        self.assertEqual(s.snapshot(input_keys=["a"]), "full")
