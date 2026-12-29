"""Scheduling invariants for historical production ingestion."""

from datetime import date, timedelta
from unittest import TestCase

from scripts.backfill.history_runner import plan


class HistoricalPlan(TestCase):
    def test_preserve_all_days_and_revisit_only_the_affected_boundary(self):
        dates = [date(2026, 1, 1) + timedelta(days=n) for n in range(240)]
        steps = list(plan(dates))
        self.assertEqual(steps[0], ("pilot", dates[-1], False))
        self.assertCountEqual([d for _, d, repeat in steps if not repeat], dates)
        for stage, old, new in (
            ("7", 1, 7),
            ("30", 7, 30),
            ("90", 30, 90),
            ("180", 90, 180),
            ("all", 180, 240),
        ):
            work = [(d, repeat) for label, d, repeat in steps if label == stage]
            self.assertEqual(work, sorted(work))
            self.assertEqual([d for d, repeat in work if not repeat], dates[-new:-old])
            self.assertEqual([d for d, repeat in work if repeat], dates[-old:][:3])

    def test_gap_larger_than_matching_window(self):
        days = [date(2026, 5, 1), date(2026, 5, 5)]
        self.assertEqual(list(plan(days)), [("pilot", days[1], False), ("7", days[0], False)])
