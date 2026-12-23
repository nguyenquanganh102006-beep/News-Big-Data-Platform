from copy import deepcopy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from replay_comparison import check_clock, compare, quantiles


def clock(n, total):
    sent = [i/5 for i in range(n)]
    return dict(rate=5, start_s=0, history_consumed_s=0.1, sent_s=sent, sends_during_history=1,
                journal_receipts=[[total-n+1, 0.1], [total, n]],
                send_to_journal_s=quantiles([0.1]+[n-t for t in sent[1:]]),
                schedule_lag_s=quantiles([0]*n))


class ComparisonTests(unittest.TestCase):
    def test_receipts(self):
        c = clock(3, 20)
        self.assertEqual(check_clock(c, 20, 3)["journal_batches"], 2)
        for receipts in ([[18, 0.1]], [[18, 0.1], [20, 0.3]], [[18, 0.1], [21, 3]],
                         [[18, 0.1], [18, 0.2], [20, 3]], [[18, 0.1], [20, 4]]):
            with self.assertRaises(ValueError):
                check_clock(dict(c, journal_receipts=receipts), 20, 3)

    def test_compare(self):
        audit = dict(exact_raw_match=True, original_history_rows=238106, live_rows=1000,
                     valid_final_keys=237868, profiles={})
        reference = dict(profiles={}, trial_id="reference", core_sha256="same")
        for name, total, status in (("overlap",239106,"unchanged"), ("holdout",238106,"inserted")):
            audit["profiles"][name] = dict(messages=total)
            reference["profiles"][name] = dict(facts_sha256="same", wire_sha256=name, revision=237868,
                statuses={status:1000}, counts=dict(messages=total, articles=237868, quarantined=238))
        actual = deepcopy(reference)
        actual["trial_id"] = "paced"
        for row in actual["profiles"].values():
            row["traffic"] = clock(1000, row["counts"]["messages"])
        def run():
            with patch("replay_comparison.load_trial", side_effect=[
                    (reference,audit,"first"), (actual,audit,"second")]):
                return compare(None,"a","b")
        self.assertEqual(run()["status"], "passed")
        for key in ("wire_sha256", "facts_sha256", "revision", "statuses", "counts"):
            with patch.dict(actual["profiles"]["holdout"], {key:None}), self.assertRaises(ValueError):
                run()
