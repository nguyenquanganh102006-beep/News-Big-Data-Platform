import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from phase6.benchmark import chain


class Handoff(unittest.TestCase):
    def test_wait_for_current_session(self):
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            self.assertTrue(chain.prior_blocker(root))
            (root/"session.txt").write_text("msg5")
            for stage,name in (("Stopped","msg5"),("measure","msg5"),("Completed","msg4"),("Completed","msg5")):
                (root/"progress.md").write_text(f"Phase 5\n\n{stage}\n\nQ1-Q6 456/456 phase5/reports/{name}")
                self.assertEqual(chain.prior_blocker(root) is None,stage=="Completed" and name=="msg5")

    def test_order_and_resume(self):
        with TemporaryDirectory() as tmp, patch.object(chain,"session",return_value=Path(tmp)):
            first=[stage for stage,_ in chain.steps("test")]
            self.assertEqual(first[-5:],["prepare","correctness","pilot","forecast","summary"])
            self.assertNotIn("official",first)
            self.assertNotIn("stress",first)
            (Path(tmp)/"lock.json").touch()
            self.assertNotIn("prepare",dict(chain.steps("test")))
            from phase6.benchmark.workloads import CONFIG, cells
            for stage in ("correctness","pilot"):
                for engine in CONFIG["engines"]:
                    for cell in cells(stage,engine):
                        directory=Path(tmp)/(cell["cell"]+"-1")
                        directory.mkdir()
                        (directory/"passed.json").touch()
            self.assertEqual(list(dict(chain.steps("test"))),["forecast","summary"])

    def test_wait_cannot_launch(self):
        with TemporaryDirectory() as tmp, patch.object(chain,"STATE",Path(tmp)), \
             patch.object(chain,"blocker",return_value="Phase 5 busy"), \
             patch.object(chain.time,"sleep",side_effect=lambda _: (Path(tmp)/"STOP").touch()), \
             patch.object(chain.subprocess,"run") as run:
            chain.coordinate("test")
            run.assert_not_called()
            self.assertIn("STOPPED",(Path(tmp)/"progress.md").read_text(encoding="utf8"))

    def test_failure_blocks_next_step(self):
        with TemporaryDirectory() as tmp, patch.object(chain,"STATE",Path(tmp)), \
             patch.object(chain,"blocker",return_value=None), patch.object(chain.subprocess,"run") as run:
            run.return_value.returncode=1
            with self.assertRaisesRegex(RuntimeError,"dataset-S"):
                chain.coordinate("test")
            self.assertEqual(run.call_count,1)
