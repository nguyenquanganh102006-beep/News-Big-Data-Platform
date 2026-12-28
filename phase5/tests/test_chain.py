"""Offline tests, no host services or benchmarks."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


class HandoffTests(unittest.TestCase):
    def setUp(self):
        try:
            from phase5 import chain
        except ModuleNotFoundError as exc:
            self.skipTest(f"Run in project venv for {exc.name}")
        self.chain = chain
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        stub = patch.multiple(chain, GOLD=self.root/"gold.md", STATE=self.root,
                              RESULTS=self.root/"results")
        stub.start()
        self.addCleanup(stub.stop)

    def test_inactive_never_contacts_docker(self):
        c = self.chain
        with patch.object(c.launch.docker, "from_env") as connect:
            for stage in ("Stopped", "init-postgres", "resume-duckdb", "report-resume"):
                c.GOLD.write_text(f"# Test\n\n{stage}\n", encoding="utf8")
                self.assertTrue(c.blockers("prepare"))
            connect.assert_not_called()

    def test_marker_alone_cannot_release(self):
        c = self.chain
        c.GOLD.write_text("# Test\n\nCompleted\n", encoding="utf8")
        with patch.object(c.launch.docker, "from_env"), patch.object(c.launch, "inspect",
             return_value={"verified": False}), patch.object(c.launch, "blockers",
             return_value=["verification required"]) as guard:
            self.assertTrue(c.blockers("smoke"))
            guard.assert_called_once_with({"verified": False}, True)

    def test_stop_before_any_workload(self):
        c = self.chain
        (self.root/"STOP").touch()
        with patch.object(c, "run") as run, self.assertRaises(SystemExit):
            c.coordinate()
        run.assert_not_called()

    def test_handoff_order_and_no_early_completion(self):
        c = self.chain
        with patch.object(c, "wait_for"), patch.object(c, "run") as run, \
             patch.object(c.report, "attempts", return_value=[]), self.assertRaises(RuntimeError):
            c.coordinate()
        self.assertEqual([call.args[0] for call in run.call_args_list],
                         ["prepare", "build", "measure"])
        self.assertIn("msg1", run.call_args.args[1])
