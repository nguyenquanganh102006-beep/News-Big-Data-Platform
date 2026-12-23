from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from replay_phase_report import breakdown, publication_audit
from test_role_replay_mixed_report import fixture


class PhaseReport(unittest.TestCase):
    def test_overlap_must_keep_physical_and_logical_gold(self):
        record = fixture("kappa", 0)
        record.update(profile="overlap", receipts=3, observed_messages=1000,
                      facts={"statuses":{"unchanged":1000}}, final_answer_sha256="answer")
        for row in record["publications"]:
            row.update(gold_sha256="a"*64, keys_sha256="keys", answer_sha256="answer", counts={})
        self.assertEqual(publication_audit(record)["reused"], 2)
        for key in ("gold_sha256", "keys_sha256", "answer_sha256", "counts", "reused"):
            with self.subTest(key=key):
                row = record["publications"][1]
                old = row[key]
                row[key] = "b"*64
                with self.assertRaisesRegex(ValueError, "Gold reuse"):
                    publication_audit(record)
                row[key] = old
        record["facts"]["statuses"] = {"inserted":1, "unchanged":999}
        with self.assertRaisesRegex(ValueError, "message outcomes"):
            publication_audit(record)

    def test_same_offset_across_phases(self):
        for strategy in ("batch", "lambda", "kappa"):
            for new in (0, 1000):
                with self.subTest(strategy=strategy, new=new):
                    record = fixture(strategy, new)
                    for row in record["publications"]:
                        row["read_started_s"] = row["read_s"]-2
                    result = breakdown(record)
                    self.assertEqual(sum(c["live"] for c in result["cuts"]), 1000)
                    p = result["p95_observation"]
                    self.assertEqual(p["dashboard_read_s"], 2)
                    self.assertEqual(p["project_to_poll_s"], 3)
                    self.assertAlmostEqual(p["total_s"], p["send_to_project_s"]+5)
                    self.assertEqual(p["offset"], 3000-new+(50 if strategy=="batch" else 562))
                    if strategy == "lambda":
                        self.assertEqual(result["speed"]["send_to_commit_s"]["n"], 1000)
                        self.assertAlmostEqual(p["send_to_commit_s"], 205-562/5)
                        self.assertAlmostEqual(p["commit_to_project_s"], 1010-205)
                        self.assertAlmostEqual(p["send_to_project_s"],
                                               p["send_to_commit_s"]+p["commit_to_project_s"])
                    else:
                        self.assertNotIn("speed", result)

    def test_reject_unmatched_or_early_commit(self):
        for change in (dict(end=2511), dict(committed_s=102), dict(committed_s=600)):
            record = fixture("lambda", 1000)
            for row in record["publications"]:
                row["read_started_s"] = row["read_s"]-2
            record["driver"]["speed"]["cuts"][0].update(change)
            with self.assertRaisesRegex(ValueError, "Lambda"):
                breakdown(record)

    def test_reject_bad_poll_clock(self):
        record = fixture("batch", 1000)
        record["publications"][0]["read_started_s"] = 0
        with self.assertRaisesRegex(ValueError, "phase ordering"):
            breakdown(record)
