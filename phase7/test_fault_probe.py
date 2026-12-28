import json
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from phase7 import fault_probe as probe


class FaultProbeTests(TestCase):
    def test_protect_busy_or_foreign_projects(self):
        for project, service in (("a2phase7", "batch"), ("production", "mongo")):
            rows = [
                json.dumps(dict(Project=project, Service=name, ID="a" * 12, State="running",
                                Name=f"a2phase7-{name}-1", Health="healthy",
                                Labels=f"com.docker.compose.project.config_files={probe.COMPOSE.resolve()}"))
                for name in probe.REQUIRED | {service}
            ]
            with patch.object(probe, "command", return_value="\n".join(rows)):
                with self.assertRaises(RuntimeError):
                    probe.isolated_stack()

    def test_target_allowlist(self):
        with patch.object(probe, "command") as cmd:
            with self.assertRaises(ValueError):
                probe.interrupt("jobmanager", "a" * 12, {})
            cmd.assert_not_called()

    def test_restore_same_container_even_if_inspection_raises(self):
        identity = "ab" * 6
        for target in probe.FAULTS:
            with patch.object(probe, "command", side_effect=["", RuntimeError("inspect"), ""]) as cmd:
                with self.assertRaisesRegex(RuntimeError, "inspect"):
                    probe.interrupt(target, identity, {})
                self.assertEqual(cmd.call_args_list[0].args[0][1],
                                 "kill" if target == "taskmanager" else "stop")
                self.assertEqual(cmd.call_args.args[0], ["docker", "start", identity])

    def test_guard_on_confirmed_backlog_including_in_flight_messages(self):
        db = SimpleNamespace(relay_receipts=SimpleNamespace(count_documents=lambda _: 1))
        submission = {"manifests": ["manifest"], "messages": {"m1": "k1", "m2": "k2"}}
        with patch.object(probe, "command", return_value="0"), \
                patch.object(probe, "mongo_head", side_effect=[5, 7]):
            backlog = probe.wait_for_backlog(db, submission, 5, 10)
            self.assertEqual(backlog["confirmed_not_committed"], 2)
            self.assertEqual(backlog["ready"], 0)
            with self.assertRaisesRegex(RuntimeError, "Backlog too small"):
                probe.wait_for_backlog(db, submission, 5, 10)

    def test_require_post_restart_commit(self):
        report = {"before": {"revision": 1, "job": "a"},
                  "start_requested_at": "2026-01-02T00:00:00+00:00"}

        def earlier(db, cursor, pending, expected, commits):
            pending.clear()
            commits["m"] = {"committed_at": "2026-01-01T23:59:59+00:00"}
            return 2

        with patch.object(probe, "find_expected_revisions", side_effect=earlier), \
                patch.object(probe.time, "sleep"):
            with self.assertRaisesRegex(RuntimeError, "No post-restart"):
                probe.observe_recovery(None, {"m": "key"}, report, probe.time.monotonic(), 10)

    def test_reject_wrong_bronze_provenance(self):
        doc = {"_id": "article", "bronze_reference": "other.manifest.json#0"}
        db = SimpleNamespace(catalog=SimpleNamespace(find=lambda *args: [doc]))
        submission = {"manifests": ["right.manifest.json"], "messages": {"m": "article"}}
        with self.assertRaisesRegex(RuntimeError, "Wrong Bronze"):
            probe.verify_shards(db, submission)

    def test_observed_rto_from_stop_includes_restart_and_poll_delay(self):
        report = {"before": {"revision": 1, "job": "a"},
                  "interrupt_at": "2026-01-01T23:59:55+00:00",
                  "start_requested_at": "2026-01-02T00:00:00+00:00"}

        def observe(db, cursor, pending, expected, commits):
            pending.clear()
            commits["m"] = {"committed_at": "2026-01-02T00:00:02+00:00"}
            return 2

        responses = [({"revision": 2}, 1),
                     ({"latest": {"completed": {"id": 7, "trigger_timestamp": 1800000000000}}}, 1)]
        with patch.object(probe, "find_expected_revisions", side_effect=observe), \
                patch.object(probe.time, "sleep"), patch.object(probe.time, "monotonic", return_value=108), \
                patch.object(probe, "http", side_effect=responses), \
                patch.object(probe, "mongo_head", return_value=2), \
                patch.object(probe, "ready_messages", return_value={"ready": 0, "unacked": 0}):
            probe.observe_recovery(None, {"m": "key"}, report, 100, 10)
        self.assertEqual(report["first_commit_after_start_s"], 2)
        self.assertEqual(report["rto_first_gold_observed_s"], 8)
        self.assertEqual(report["missing_confirmed_messages"], 0)
