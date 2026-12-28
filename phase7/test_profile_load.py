from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import unittest
from unittest.mock import patch

from phase7 import profile_load as load


class LoadTests(unittest.TestCase):
    def test_layout_checks_every_file_and_batch_presence(self):
        listing = "\n".join(f"-rw-r--r--   2 root group 8 2026-12-27 10:00 /trial/{path}"
                            for path in ("bronze/2026-12-27/a.orc", "silver/stream/2026-12-27/05/b.orc",
                                         "silver/batch/2026-12-27/c.orc", "bronze/2026-12-27/a.manifest.json"))
        with patch.object(load.sweep, "compose", return_value=listing) as call:
            self.assertEqual(load.verify_layout("/trial", True)["orc_files"],
                             {"bronze": 1, "silver/stream": 1, "silver/batch": 1})
            with self.assertRaises(ValueError):
                load.verify_layout("/trial", False)
            call.return_value = listing + "\n-rw-r--r-- 3 root group 2 2026-12-27 10:00 /trial/bronze/a.manifest.json"
            with self.assertRaisesRegex(ValueError, "RF2"):
                load.verify_layout("/trial", True)

    def test_overlap_excludes_boundary_requests_but_counts_errors(self):
        start = datetime(2026, 12, 27, tzinfo=timezone.utc)
        end = start + timedelta(seconds=2)
        def record(client, sec, gap):
            stamp = start + timedelta(seconds=sec)
            return {"client": client, "query": "Q1", "gap": gap, "ms": 1,
                    "start": stamp.isoformat(), "end": (stamp + timedelta(milliseconds=1)).isoformat()}
        rows = [record(0, -1, 2), record(0, 0, 0), record(1, 1, 1), record(0, 2, 2),
                dict(record(0, 1, 0), error="HTTPError")]
        result = load.dashboard_metrics(rows, 2, start, end)
        self.assertEqual(result["qps"], 1)
        self.assertEqual(result["stale_rate"], .5)
        self.assertAlmostEqual(result["error_rate"], 1/3)
        self.assertIsNone(result["latency_ms"]["p99"])
        with self.assertRaises(ValueError):
            load.dashboard_metrics(rows, 4, start, end)

    def test_window_timing_and_conflict_count(self):
        record = {"started": "2026-12-27T00:00:00+00:00", "finished": "2026-12-27T00:00:02+00:00",
                  "attempts": 3, "conflicts": 2, "revision": 88}
        with patch.object(load.bench, "command", return_value="WINDOW " + json.dumps(record)) as command:
            batch = load.timed_batch([], 99, record["started"])
            self.assertEqual(batch["window"]["seconds"], 2)
            command.return_value = "WINDOW " + json.dumps(dict(record, attempts=2))
            with self.assertRaises(RuntimeError):
                load.timed_batch([], 99, record["started"])

    @unittest.skipUnless(Path("data_artifacts/phase77/S.json").exists(), "Frozen S unavailable")
    def test_fixture_separates_partitions_and_crosses_matching_boundary(self):
        base, fresh, cutoff = load.fixtures(Path("data_artifacts/phase77/S.json"))
        self.assertEqual((len(base), len(fresh)), (34, 130))
        self.assertLess(max(r["pub_date"] for r in base), cutoff)
        self.assertGreaterEqual(min(r["pub_date"] for r in fresh), cutoff)
        self.assertEqual(datetime.fromisoformat(base[-1]["pub_date"]) -
                         datetime.fromisoformat(base[-2]["pub_date"]), timedelta(hours=6))
        self.assertIn("fictional-live", fresh[39]["link"])
