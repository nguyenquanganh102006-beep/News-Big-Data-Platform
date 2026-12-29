import unittest
from types import SimpleNamespace

from phase7.profile_arrivals import PROJECT, RATES, coverage, select, ticks, trend, validate


class ArrivalsTest(unittest.TestCase):
    def test_no_rounding_drift_or_truncation_of_partial_ticks(self):
        for rate in RATES:
            for duration in (18, 72, 100, 3600):
                bursts = list(ticks(rate, duration))
                self.assertEqual(sum(size for _, size in bursts), rate * duration // 3600)
                self.assertEqual(bursts[-1][0], duration)
                total = 0
                for elapsed, size in bursts:
                    total += size
                    self.assertLess(abs(total - rate * elapsed / 3600), 1)
        with self.assertRaises(ValueError):
            list(ticks(1000, 3))

    def test_distinct_offsets_preserve_order_inside_utc_day(self):
        rows = [
            dict(article_key="x", pub_date="2026-02-02T10:00:00+00:00"),
            dict(article_key="y", pub_date="2026-02-02T00:30:00+07:00"),
            dict(article_key="x", pub_date="2026-01-01T00:00:00+00:00"),
            dict(article_key="z", pub_date="2026-02-02T09:00:00+00:00"),
        ]
        self.assertEqual(select(rows, 0, 1), [("2026-02-01", rows[1])])
        self.assertEqual(select(rows, 1, 2), [("2026-02-02", rows[0]), ("2026-02-02", rows[3])])
        with self.assertRaises(ValueError):
            select(rows, 1, 3)

    def test_guard_rejects_shared_destinations(self):
        valid = dict(project=PROJECT, execute=True, database="sweep77_b2", hdfs_root="/sweep77_b2")
        validate(SimpleNamespace(**valid))
        for change in (dict(database="phase7_gold"), dict(execute=False), dict(hdfs_root="/a2"),
                       dict(project="a2phase7"), dict(hdfs_root="/other/../a2")):
            with self.assertRaises(ValueError):
                validate(SimpleNamespace(**{**valid, **change}))

    def test_backlog_after_bursts_uses_only_prior_commits(self):
        bursts = [dict(elapsed_s=i, count=3, published=f"2026-12-01T00:00:{i:02}+00:00") for i in [5, 10, 15]]
        commits = {i: {"committed_at": f"2026-12-01T00:00:{i:02}+00:00"} for i in [7, 10, 11, 12, 20]}
        result = trend(bursts, commits)
        self.assertEqual([r["uncommitted"] for r in result["series"]], [3, 4, 5])
        self.assertAlmostEqual(result["slope_per_second"], .2)

    def test_readbacks_check_bronze_ordinal_silver_reference_and_receipt(self):
        bursts = [dict(count=2, manifest="m", sha256="digest")]
        db = SimpleNamespace(
            relay_receipts=SimpleNamespace(find=lambda *args: [{"_id": "m", "sha256": "digest"}]),
            catalog=SimpleNamespace(find=lambda *args: [
                {"_id": "x", "bronze_reference": "m#0", "silver_manifest": "s", "late_arrival": True},
                {"_id": "y", "bronze_reference": "m#0", "silver_manifest": "s"}]))
        result = coverage(db, bursts, ["x", "y"])
        self.assertEqual(result["catalog_keys"], 2)
        self.assertEqual(result["confirmed_manifests"], 1)
        self.assertEqual(result["provenance_matches"], 1)
        self.assertEqual(result["late"], 1)
