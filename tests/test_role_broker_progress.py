from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from broker_progress import forecast


class ProgressTests(unittest.TestCase):
    def setUp(self):
        self.start = datetime(2026, 12, 19, 23, 58, tzinfo=timezone.utc)
        self.jobs = []
        self.steps = {}
        for name in ("a_r1", "b_r1", "b_r2", "a_r2"):
            for suffix in ("_start", "", "_check", "_stop"):
                self.jobs.append(dict(name=name+suffix, output=dict(expected=dict(candidate=name[0]))))

    def record(self, index, start, stop=None):
        entry = dict(started_at=(self.start+timedelta(seconds=start)).isoformat())
        if stop is not None:
            entry.update(finished_at=(self.start+timedelta(seconds=stop)).isoformat(), exit_code=0)
        self.steps[self.jobs[index]["name"]] = dict(status="passed" if stop is not None else "running",
                                                   attempts=[entry])

    def test_missing_profile_does_not_borrow_from_another(self):
        for i in range(4):
            self.record(i, i, i+1)
        report = forecast(self.jobs, self.steps, self.start+timedelta(seconds=4))
        self.assertIsNone(report["estimated_remaining_s"])
        self.assertEqual(report["missing_history"], ["b"])

    def test_remaining_includes_setup_and_validation(self):
        for i in range(4):
            self.record(i, i*10, i*10+10)
            self.record(i+4, 40+i*20, 60+i*20)
        self.record(8, 120)
        report = forecast(self.jobs, self.steps, self.start+timedelta(seconds=125))
        self.assertEqual(report["completed"], ["a_r1", "b_r1"])
        self.assertEqual(report["estimated_remaining_s"], 115)
        self.assertEqual(report["projected_end"], "2026-12-20T00:02:00+00:00")
        self.steps["b_r2_start"]["status"] = "failed"
        with self.assertRaises(ValueError):
            forecast(self.jobs, self.steps, self.start)
