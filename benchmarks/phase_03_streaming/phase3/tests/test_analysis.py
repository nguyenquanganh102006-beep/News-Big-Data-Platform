"""Pure statistical and eligibility invariants. No Kafka or result files."""
from math import isclose
import unittest

from phase3.analysis import describe, gate, med, messages, percentile, sustainable, weights


class AnalysisTests(unittest.TestCase):
    def test_nearest_rank_and_rare_tail(self):
        self.assertEqual(describe([3, 1, 2])["sd"], 1)
        self.assertEqual(percentile(range(100), 99), 98)
        self.assertIsNone(percentile(range(99), 99))
        self.assertIsNone(percentile([], 50))

    def test_zero_is_observed_but_null_is_not(self):
        self.assertEqual(med([{"sample": 0}], "sample"), 0)
        self.assertIsNone(med([{"sample": 0}, {"sample": None}], "sample"))
        self.assertEqual(messages([{"messages": [{"x": 0}, {"x": None}, {}, {"x": 7}]}], "x"), [0, 7])

    def test_two_successful_rate_repeats_required(self):
        base = dict(benchmark_id="B3", offered_rate=10, sustainable=True,
                    status="completed", correctness_status="pass", missing_count=0, duplicate_count=0)
        rows = [dict(base, repeat_id=i) for i in (1, 2)]
        self.assertIsNone(sustainable(rows[:1]))
        self.assertIsNone(sustainable(rows[:1]*2))
        self.assertEqual(sustainable(rows), 10)
        rows[1]["sustainable"] = False
        self.assertIsNone(sustainable(rows))

    def test_weights_and_missing_runs(self):
        self.assertTrue(all(isclose(sum(w), 100) for _, w in weights()))
        self.assertIsNone(sustainable([]))
        eligibility, ranking = gate([])
        self.assertFalse(any(r["eligible"] for r in eligibility))
        self.assertEqual(ranking, [])
