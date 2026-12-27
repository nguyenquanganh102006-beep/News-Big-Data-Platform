"""Validate open-loop schedules without starting Kafka or processing any article."""
from collections import Counter
import json
import unittest

from phase3.scenarios import FAULTS, PROFILE, scenarios


class ReplayTest(unittest.TestCase):
    def test_budgets(self):
        plans = scenarios("full", 31)
        self.assertEqual(plans, scenarios("full", 31))
        self.assertEqual(Counter(p["benchmark_id"] for p in plans),
                         dict(B0=1, B1=2, B2=3, B3=3, B4=3, B5=8, B6=1))
        self.assertEqual(sum(len(p["indices"]) for p in plans), 947)
        self.assertEqual({p["scenario"] for p in plans if p["benchmark_id"] == "B5"}, set(FAULTS))
        for plan in plans:
            self.assertEqual(len(plan["delays"]), len(plan["indices"]))
            self.assertTrue(all(d >= 0 for d in plan["delays"]))
            if plan["rate"]:
                self.assertAlmostEqual(sum(plan["delays"]), (len(plan["indices"])-1)/plan["rate"])

    def test_trace(self):
        profile = json.loads(PROFILE.read_bytes())["phase3"]
        plans = [p for p in scenarios("full", 31) if p["benchmark_id"] == "B1"]
        trace, fast = plans
        self.assertEqual(trace["indices"], profile["capture_order"][:51])
        self.assertAlmostEqual(sum(trace["delays"]), 29.746003)
        self.assertAlmostEqual(sum(fast["delays"])*100000, profile["captured_offset_s"][-1])
        self.assertEqual(sorted(fast["indices"]), list(range(100)))
        self.assertAlmostEqual(sum(scenarios("sparse",31)[0]["delays"]), 28512)

    def test_controls(self):
        by_name = {p["scenario"]:p for p in scenarios("full",31)}
        self.assertEqual(len(set(by_name["F3"]["indices"])), 20)
        self.assertEqual(len(by_name["F3"]["indices"]), 24)
        self.assertEqual(sorted(by_name["F4"]["indices"]), list(range(20)))
        self.assertEqual(by_name["F4"]["indices"][-1], 0)
        states = [p for p in by_name.values() if p["benchmark_id"] == "B4"]
        self.assertEqual([p["history_n"] for p in states], [50,400,800])
        self.assertEqual(len({tuple(p["indices"]) for p in states}), 1)
        pilot, = scenarios("pilot", 31)
        self.assertEqual(pilot["history_n"], 0)
        self.assertTrue(all(k.startswith("p") for k in pilot["indices"]))


if __name__ == "__main__":
    unittest.main()
