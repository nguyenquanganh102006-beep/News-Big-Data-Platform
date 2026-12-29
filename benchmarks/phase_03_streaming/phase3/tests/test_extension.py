"""Validate protocol arithmetic, not measured engine behaviour."""
from unittest import TestCase

from phase3.extension_plan import plans, replay, schedule
from phase3.progress import plan, original_plan
from phase3.load_metrics import _classify


class ExtensionTest(TestCase):
    def test_fixed_counts(self):
        self.assertEqual((len(original_plan()),len(plan())),(215,265))
        self.assertEqual(sum(plan().values()),29630)
        self.assertEqual(len(list(schedule())),50)
        self.assertEqual(sum(p["count"] for p,_,_ in schedule() if p["benchmark_id"]=="B7"),19200)
        loads = [p for p in plans() if p["benchmark_id"]=="B7"]
        self.assertEqual([p["count"] for p in loads],[120,600,1200])
        for p in loads:
            r = replay(p)
            self.assertEqual(len(set(r["indices"])),p["count"])
            self.assertEqual(r["history_n"],"5000")
            self.assertAlmostEqual(sum(r["delays"])+1/p["rate"],120)

    def test_classification_boundaries(self):
        rule = dict(producer_ok=True,memory_pressure=False,steady_throughput=5,lag_growth=0,lag_at_stop=0)
        self.assertEqual(_classify(rule,5,True),"Stable")
        self.assertEqual(_classify(dict(rule,lag_growth=1),5,True),"Backlogged")
        self.assertEqual(_classify(dict(rule,lag_growth=1,steady_throughput=2),5,True),"Saturated")
        self.assertEqual(_classify(dict(rule,producer_ok=False),5,True),"Failed")
        self.assertEqual(_classify(rule,5,False),"Failed")
