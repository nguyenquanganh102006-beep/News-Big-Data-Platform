"""B6 guards and integrity rules without any service or network access."""
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from phase7 import profile_recovery as b6


class RecoveryProfileTests(unittest.TestCase):
    def test_oracle_isolates_workstation_review_and_restores_path(self):
        from a2 import processing
        original = processing.REVIEW
        with patch.object(b6, "_oracle", side_effect=lambda *_: processing.REVIEW.exists()):
            self.assertFalse(b6.oracle(None, []))
        self.assertEqual(processing.REVIEW, original)

    def test_storage_guard(self):
        own = {"Type": "volume", "Name": b6.PROJECT + "_mongo"}
        anonymous = {"Type": "volume", "Name": "a"*64}
        b6.validate_mounts("mongo", [own, anonymous])
        for mounts in ([anonymous], [own, dict(own, Name="a2phase7_mongo")],
                       [own, {"Type": "bind", "RW": True}]):
            with self.assertRaises(RuntimeError):
                b6.validate_mounts("mongo", mounts)

    def test_refuse_unrelated_projects_and_unhealthy_stack(self):
        with patch.object(b6, "command", return_value="") as docker:
            for name in ("a2phase7", "a2phase7-bench-sweep77", "arbitrary"):
                with self.assertRaises(ValueError):
                    b6.isolated(name)
            docker.assert_not_called()
            with self.assertRaises(RuntimeError):
                b6.isolated(b6.PROJECT)
            self.assertEqual(docker.call_count, 1)

    def test_execution_requires_explicit_isolation(self):
        with patch("sys.argv", ["B6", "--project", b6.PROJECT, "--execute", "--output", "unused"]), \
                patch("sys.stderr"), patch.object(b6, "isolated") as guard:
            with self.assertRaises(SystemExit):
                b6.main()
            guard.assert_not_called()

    def test_incident_scope_and_integrity(self):
        rows = [{"article_key": str(i), "source": "vnexpress", "title": "example",
                 "description": "fixture", "pub_date": "2026-11-29T11:00:00+00:00"}
                for i in range(557)]
        payload = json.dumps(rows).encode()
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "S.json"
            path.write_bytes(payload)
            with self.assertRaises(ValueError):
                b6.fixture(path, "rabbitmq")
            with patch.object(b6, "S_SHA", sha256(payload).hexdigest()):
                keys = set()
                for service in b6.FAULTS:
                    selected = b6.fixture(path, service)
                    self.assertEqual(b6.fixture(path, service), selected)
                    self.assertEqual(len(selected), 34)
                    self.assertEqual(sorted(selected, key=lambda r: r["pub_date"]), selected)
                    for row in selected:
                        self.assertNotIn(row["article_key"], keys)
                        keys.add(row["article_key"])

    def test_unchanged_sequence_required(self):
        expected = {"m1": "a", "m2": "b"}
        a = {"article_key": "a", "revision": 11}
        b = {"article_key": "b", "revision": 12}
        commits = {"m1": a, "m2": b}
        b6.check_commits(expected, commits, 10, 12)
        for item in ({"m2": b}, {"m1": b, "m2": a}, dict(commits, m3=b),
                     dict(commits, m1=dict(a, revision=12)), dict(commits, m2=dict(b, article_key="x"))):
            with self.assertRaises(RuntimeError):
                b6.check_commits(expected, item, 10, 12)
        with self.assertRaises(RuntimeError):
            b6.check_commits(expected, commits, 10, 13)

    def test_trace_ignores_unrelated_logs(self):
        result = Mock(stdout='P77 {"stage":"flink_checkpoint_ack","end_ms":23,"acked":1}\n',
                      stderr='WARN test\nP77 {"stage":"rabbit_queue_wait","end_ms":19,"redelivered":1}\n'
                             'P77 {"stage":"flink_prepare","end_ms":20}\n')
        with patch.object(b6.subprocess, "run", return_value=result):
            trace = b6.queue_trace("container", "start")
        self.assertEqual([i["end_ms"] for i in trace], [19, 23])
