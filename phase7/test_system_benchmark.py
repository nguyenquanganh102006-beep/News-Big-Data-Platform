from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import TestCase

from phase7.system_benchmark import find_expected_revisions, resource_summary, summary


class BenchmarkCollectorTests(TestCase):
    def test_sample_units_and_small_percentile_guard(self):
        combined = resource_summary([
            {"containers": [{"MemUsage": "1MiB / 2GiB", "CPUPerc": "150%"},
                            {"MemUsage": "10kB / 2GiB", "CPUPerc": "1%"}],
             "queue": {"ready": 7, "unacked": 2}},
            {"queue_error": "Timeout"},
        ])
        self.assertEqual(combined["memory_bytes"]["max"], 2**20 + 10_000)
        self.assertEqual(combined["cpu_cores"]["p50"], 1.51)
        self.assertEqual(combined["backlog_messages"]["max"], 9)
        self.assertIsNone(summary(range(999))["p99"])
        self.assertIsNotNone(summary(range(1000))["p99"])

    def test_only_expected_stream_commits_and_duplicate_gate(self):
        stamp = datetime(2026, 1, 1, tzinfo=timezone.utc)

        class Cursor(list):
            def sort(self, name, order):
                return sorted(self, key=lambda row: row[name], reverse=order < 0)

        unrelated = dict(_id=5, operation_id="batch-a", committed_at=stamp)
        expected = dict(_id=6, operation_id="stream-xyz-payload", committed_at=stamp)
        db = SimpleNamespace(revisions=SimpleNamespace(find=lambda *args: Cursor([expected, unrelated])))
        pending, keys, commits = {"xyz"}, {"xyz": "article"}, {}
        self.assertEqual(find_expected_revisions(db, 4, pending, keys, commits), 6)
        self.assertEqual(pending, set())
        self.assertEqual(commits["xyz"]["article_key"], "article")
        with self.assertRaisesRegex(RuntimeError, "Repeated Gold"):
            find_expected_revisions(db, 4, pending, keys, commits)
