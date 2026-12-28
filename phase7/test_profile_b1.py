"""Offline B1 checks. No containers or writes to archived runs."""
import gzip
from hashlib import sha256
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from phase7.profile_b1 import metrics, sampler, validate


class BenchmarkTests(unittest.TestCase):
    def test_observations_not_unique_keys(self):
        payload = b'[{"article_key":"A"},{"article_key":"A"},{"article_key":"B"}]'
        expected = dict(sha256=sha256(payload).hexdigest(), observations=3, unique_keys=2)
        validate(payload, expected, 2)
        with self.assertRaises(ValueError):
            validate(payload + b" ", expected, 2)
        with self.assertRaises(ValueError):
            validate(payload, expected, 3)

    def test_archived_measurement_and_missing_observation(self):
        root = Path("docs/phase7/phase77")
        expected = json.loads((root/"datasets.json").read_bytes())["datasets"]["S"]
        report = json.loads((root/"baseline01/run.json").read_bytes())
        oracle = json.loads((root/"baseline01/oracle.json").read_bytes())
        with gzip.open(root/"baseline01/stages.jsonl.gz") as spans:
            result = metrics(report, oracle, expected, map(json.loads, spans))
        self.assertGreater(result["matching_rows_per_active_second"], 0)
        self.assertEqual(result["unique_articles"], 1000)
        report["stream"]["committed"] -= 1
        with self.assertRaisesRegex(ValueError, "cardinality"):
            metrics(report, oracle, expected, [])

    @patch("phase7.profile_b1.sweep.wait_until")
    @patch("phase7.profile_b1.subprocess.Popen")
    def test_sampler_stopped_after_error(self, popen, wait):
        child = popen.return_value
        child.poll.return_value = None
        with self.assertRaisesRegex(ValueError, "interrupted"):
            with sampler(Path("dummy"), 30):
                raise ValueError("interrupted")
        child.terminate.assert_called_once()
        child.wait.assert_called_once()
