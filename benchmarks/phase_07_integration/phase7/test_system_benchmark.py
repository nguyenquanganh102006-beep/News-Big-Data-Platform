from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from phase7.system_benchmark import find_expected_revisions, resource_summary, summary


class BenchmarkCollectorTests(TestCase):
    def test_include_one_off_workers_in_project_samples(self):
        from phase7 import system_benchmark as bench
        with patch.object(bench, "command", side_effect=["a" * 12, "a2phase7", "relay\nbatch\n"]) as cmd:
            self.assertEqual(bench.containers(["docker", "compose"]), ["relay", "batch"])
            self.assertEqual(cmd.call_args.args[0][-1], "label=com.docker.compose.project=a2phase7")

    def test_each_burst_has_its_own_latency_origin(self):
        from phase7 import system_benchmark as bench
        args = SimpleNamespace(burst_size=1, interval=5, timeout=90, concurrent_batch=False,
                               poll_interval=.1, analytics="http://example.invalid")
        first = {"started": "2026-01-01T00:00:00+00:00", "messages": {"a": "k1"}, "manifests": []}
        second = {"started": "2026-01-01T00:00:05+00:00", "published": "2026-01-01T00:00:06+00:00",
                  "messages": {"b": "k2"}, "manifests": []}
        def collect(db, cursor, pending, expected, commits):
            for i, key in enumerate(expected):
                commits[key] = {"revision": i+1, "committed_at": f"2026-01-01T00:00:0{1+i*5}+00:00"}
            pending.clear()
            return 2
        report = {}
        with patch.object(bench, "submit", return_value=(first, None)), \
             patch.object(bench, "publish_fixture", return_value=second), \
             patch.object(bench.time, "monotonic", side_effect=[0, 6, 6]), \
             patch.object(bench, "find_expected_revisions", side_effect=collect), \
             patch.object(bench, "http", return_value=({"revision": 2}, 10)), \
             patch.object(bench, "ready_messages", return_value={"ready": 0, "unacked": 0}):
            bench._measure_fixture(None, None, None, 0, [{}, {}], "run", args, report)
        self.assertEqual(report["stream"]["committed"], 2)
        self.assertEqual(report["stream"]["bronze_to_gold_ms"]["max"], 1000)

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
