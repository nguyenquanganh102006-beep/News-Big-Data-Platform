from collections import defaultdict
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"benchmark"))
from p7_interaction_report import summarize
from interaction import bounded_poll, schedule


class InteractionTests(unittest.TestCase):
    def test_broker_limit_preserves_smaller_requests(self):
        poll = bounded_poll(lambda **kw: kw, 16)
        self.assertEqual(poll(75, 512), {"timeout_ms":75,"max_records":16})
        self.assertEqual(poll(max_records=3)["max_records"], 3)

    def test_paired_contrasts(self):
        groups = defaultdict(list)
        for name, engine, broker, cap, rep in schedule():
            # A fixed Spark + Redis interaction of 2 seconds, with round drift.
            delay = rep + 2*(engine=="spark" and broker=="redis512")
            groups[engine,broker,cap].append(dict(rep=rep, visible=dict(p95=delay),
                journal=dict(send_to_journal_s=dict(p95=1)), batch=dict(max=10), at_limit=0, above_60s=0))
        report = summarize(groups)
        self.assertEqual(len(report["paired_p95_delta_s"]), 12)
        self.assertEqual(report["interactions_s"]["16"]["pairs"], [2]*5)
        self.assertEqual(report["interactions_s"]["spark"]["pairs"], [0]*5)
        groups["polars","kafka",512].pop()
        with self.assertRaises(ValueError):
            summarize(groups)
