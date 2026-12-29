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

    def test_locked_marker_does_not_abort_measurement(self):
        c=self.chain
        with patch.object(c.time,"sleep"), patch.object(Path,"replace",side_effect=PermissionError), patch("builtins.print"):
            c.status("measure","first")
        c.status("measure","second")
        self.assertIn("second",(self.root/"progress.md").read_text(encoding="utf8"))

    def test_retry_then_publish(self):
        c=self.chain
        with patch.object(c.time,"sleep"), patch.object(Path,"replace",side_effect=[PermissionError(),None]) as write:
            c.status("measure","retry")
            self.assertEqual(write.call_count,2)

    def test_attach_preserves_worker_and_requires_success(self):
        c=self.chain
        log="20261228-104232-210486-measure.log"
        (self.root/log).touch()
        (self.root/"session.txt").write_text(c.SESSION)
        with patch.object(c.psutil,"Process") as process, patch.object(c,"boundary"), patch.object(c,"complete") as complete, patch.object(c,"run") as run:
            proc=process.return_value
            proc.name.return_value="powershell.exe"
            proc.cwd.return_value=str(c.launch.ROOT)
            proc.cmdline.return_value=["-File","phase5/measure.ps1","-Session",c.SESSION,"-Python",c.PY]
            proc.wait.return_value=1
            with self.assertRaises(RuntimeError):
                c.attach(123,log)
            complete.assert_not_called()
            proc.wait.return_value=0
            c.attach(123,log)
            complete.assert_called_once()
            run.assert_not_called()
            proc.terminate.assert_not_called()
            proc.cmdline.return_value=[]
            with self.assertRaises(ValueError):
                c.attach(123,log)
