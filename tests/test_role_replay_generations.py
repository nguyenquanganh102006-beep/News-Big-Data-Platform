import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from replay_generations import Delivery, Generations


def fixture():
    def item(hour, title):
        article = dict(title=title, source="tuoitre", link="https://tuoitre.vn/test.htm",
                       pub_date="2026-11-17T08:00:00+07:00", content="", description="",
                       crawled_at=f"2026-12-01T{hour}:00:00+00:00")
        return json.dumps(dict(article=article, bronze_reference="synthetic-W5")).encode()
    return [Delivery(i, msg) for i, msg in enumerate(
        [item("08", "Initial"), item("09", "Corrected"), item("08", "Initial")])]


def project(frame, path, version):
    return frame["title"].to_list()


class ReplayGenerationTests(unittest.TestCase):
    def test_stale_capture_with_overlap_and_restart(self):
        for strategy in ("batch", "lambda", "kappa"):
            with self.subTest(strategy=strategy), TemporaryDirectory() as root:
                run = Generations(root, fixture(), strategy)
                master = run.prefix(1) if strategy == "lambda" else None
                first = run.publish(run.stage(1, "a", project, master))
                abandoned = run.stage(2, "a", project, master)
                run = Generations(root, fixture(), strategy)
                self.assertEqual(run.current(), first)
                updated = run.publish(run.stage(3, "a", project, master))
                self.assertEqual((updated["revision"], updated["end"]), (2, 3))
                self.assertEqual(updated["answer"], ["Corrected"])
                self.assertEqual(updated["cutoff"], int(strategy != "batch"))
                with self.assertRaises(ValueError):
                    run.publish(abandoned)
                rebuilt = run.publish(run.stage(3, "b", project, master))
                self.assertEqual(rebuilt["cutoff"], int(strategy == "lambda"))
                self.assertEqual(rebuilt["answer"], updated["answer"])

    def test_bad_log_and_modified_output(self):
        with TemporaryDirectory() as root:
            with self.assertRaises(ValueError):
                Generations(root, fixture()[1:], "kappa")
            run = Generations(root, fixture(), "kappa")
            value = run.publish(run.stage(1, "v", project))
            with self.assertRaises(ValueError):
                Generations(root, [Delivery(0, b"another")], "kappa").current()
            (Path(root)/value["id"]/"journal.duckdb").write_bytes(b"modified")
            with self.assertRaises(ValueError):
                run.current()
