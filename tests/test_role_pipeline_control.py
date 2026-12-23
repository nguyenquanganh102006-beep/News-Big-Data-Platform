from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock
from redis.exceptions import TimeoutError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from redis_pipeline_control import PipelineProducer
from pipeline_trial import matched_plan, CONTROL


class PipelineTests(unittest.TestCase):
    def test_large_cohort_uses_frozen_50k_and_both_engines(self):
        spec = matched_plan("previous", workload="bulk50")
        workers = spec["jobs"][1::4]
        self.assertEqual(len(workers),10)
        self.assertTrue(all(w["output"]["expected"]["input_rows"] == 50000 for w in workers))
        self.assertEqual({w["output"]["expected"]["candidate"] for w in workers},{"kafka","redis512"})
        with self.assertRaises(ValueError):
            matched_plan("previous",workload="regular")

    def test_matched_cohort(self):
        plan = matched_plan("predecessor")
        self.assertEqual(len(plan["jobs"]), 40)
        trials = plan["jobs"][1::4]
        self.assertEqual([job["output"]["expected"]["candidate"] for job in trials].count("kafka"), 5)
        for job in trials:
            self.assertTrue(job["args"][0].endswith("/pipeline_trial.py"))
            self.assertEqual(job["output"]["expected"]["producer_control"], CONTROL)

    def setUp(self):
        self.broker = MagicMock()
        self.sender = PipelineProducer(self.broker, "x", lambda x:x)
        self.pipe = self.broker.client.pipeline.return_value.__enter__.return_value

    def test_bound_and_tail(self):
        self.pipe.execute.side_effect = [[1]*128, [1,1]]
        futures = [self.sender.send("x", b"value") for _ in range(130)]
        self.assertEqual(self.sender.confirmed, 128)
        self.assertEqual([f.get(10).offset for f in futures], list(range(130)))
        self.assertEqual(self.pipe.execute.call_count, 2)
        self.assertEqual(self.sender.confirmed, 130)
        self.broker.client.pipeline.assert_called_with(transaction=False)

    def test_partial_timeout(self):
        self.pipe.execute.side_effect = [TimeoutError(), [0,1]]
        first = self.sender.send("x", b"a")
        self.sender.send("x", b"b")
        first.get(10)
        self.assertEqual(self.sender.retries, 1)
        self.assertEqual(self.sender.confirmed, 2)
        calls = self.pipe.eval.call_args_list
        self.assertEqual(calls[:2], calls[2:])

    def test_no_false_receipt(self):
        self.pipe.execute.return_value = [0]
        receipt = self.sender.send("x", b"a")
        with self.assertRaises(ValueError):
            receipt.get(1)
        with self.assertRaises(RuntimeError):
            receipt.get(1)
        self.assertEqual(self.sender.confirmed, 0)
