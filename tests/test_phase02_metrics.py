from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from scripts.phase02_metrics import Meter, compare, digest, run_pair


class MetricsTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        config = self.root / "config.json"
        config.write_text(json.dumps(dict(runs=2, target_seconds=600,
                                          scenarios={"serving": {"expected": 2}})))
        manifest = self.root / "manifest.json"
        manifest.write_text(json.dumps({"config_sha256": sha256(config.read_bytes()).hexdigest()}))

        def initialize(i):
            folder = self.root / str(i)
            folder.mkdir(exist_ok=True)
            return folder

        def process(folder, meter):
            (folder / "result").write_bytes(b"ok")
            meter.record(10)
            meter.record(20)

        self.args = dict(technology="fixture", scenario="serving", config=config,
                         expected=2, manifest=manifest, initialize=initialize,
                         prepare=lambda folder: [], process=process, storage=lambda p: p,
                         outputs=lambda folder: [{"value": 1}], report=self.root / "a.json")

    def test_config_drift(self):
        self.args["config"].write_bytes(self.args["config"].read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "frozen dataset"):
            run_pair(**self.args)

    def test_order_and_duplicates(self):
        self.assertEqual(digest([{"a": 1, "b": 2}, {}]), digest([{}, {"b": 2, "a": 1}]))
        self.assertNotEqual(digest([{}]), digest([{}, {}]))

    def test_over_target_does_not_truncate(self):
        with patch("scripts.phase02_metrics.perf_counter", side_effect=[1, 601, 602]):
            meter = Meter()
            meter.progress(3)
            meter.record(200)
        result = meter.metrics(601, "articles")
        self.assertTrue(result["over_target"])
        self.assertEqual(result["completed_by_600s"], 3)
        self.assertEqual(result["completed"], 4)
        self.assertAlmostEqual(result["articles_per_s"], 4 / 601)

    def test_pair_and_equivalence(self):
        result = run_pair(**self.args)
        self.assertTrue(result["valid"], result)
        self.assertEqual(len(result["runs"]), 2)
        self.assertEqual(result["summary"]["p50_ms"], {"mean": 10, "abs_diff": 0})
        self.assertEqual(result["summary"]["p99_ms"]["mean"], 20)
        self.assertEqual(result["summary"]["q2_ms"]["mean"], 20)
        self.assertEqual(result["summary"]["delta_bytes"]["mean"], 2)
        self.assertIn("queries_per_s", result["summary"])
        with self.assertRaises(FileExistsError):
            run_pair(**self.args)
        other = self.root / "b.json"
        run_pair(**dict(self.args, technology="other", report=other, outputs=lambda env: [{}]))
        self.assertFalse(compare(self.args["report"], other))
        self.assertTrue(compare(other, other))

    def test_inconsistent_state(self):
        result = run_pair(**dict(self.args, prepare=lambda folder: [folder.name]))
        self.assertFalse(result["valid"])
        self.assertFalse(result["initial_equal"])
        with self.assertRaises(ValueError):
            compare(self.args["report"], self.args["report"])

    def test_no_retry_and_no_reduced_input(self):
        with self.assertRaises(ValueError):
            run_pair(**dict(self.args, expected=1))

        def partial(folder, meter):
            meter.progress()
            if folder.name == "1":
                raise RuntimeError("failed")

        result = run_pair(**dict(self.args, process=partial))
        self.assertFalse(result["valid"])
        self.assertEqual([x["status"] for x in result["runs"]], ["error", "count_mismatch"])
        self.assertEqual(result["runs"][0]["metrics"]["completed"], 1)
