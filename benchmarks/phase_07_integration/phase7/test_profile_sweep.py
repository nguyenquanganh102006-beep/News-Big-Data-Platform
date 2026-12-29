import unittest
from unittest.mock import patch

from phase7.profile_sweep import FACTORS, LEGACY, Config, guard, logical_state, select, sweep


class Collection:
    def __init__(self, rows):
        self.rows = rows

    def find(self, *args):
        return self

    def sort(self, *args):
        return self.rows


class Database(dict):
    revisions = None

    def __missing__(self, key):
        return Collection([])


def result(config, rate=10, p95=1):
    return dict(config=vars(config), namespace=str(config), rate=rate, peak_ram_bytes=1,
                p95_ms=p95, peak_cores=1, state="same")


class SweepTest(unittest.TestCase):
    def test_disposable_only(self):
        with patch("phase7.profile_sweep.command") as command:
            with self.assertRaises(ValueError):
                guard("a2phase7")
            command.assert_not_called()

    def test_controlled_factors_reuse_identical_trials(self):
        calls = []
        report = sweep(lambda c: calls.append(c) or result(c))
        self.assertEqual(calls[0], LEGACY)
        self.assertEqual(len(calls), 11)
        self.assertEqual(len(set(calls)), len(calls))
        for (factor, values), group in zip(FACTORS, report["rounds"]):
            configs = [next(c for c in calls if str(c) == trial) for trial in group["trials"]]
            self.assertEqual([getattr(c, factor) for c in configs], list(values))
            for other, _ in FACTORS:
                if other != factor:
                    self.assertEqual(len({getattr(c, other) for c in configs}), 1)

    def test_latency_tiebreak_and_correctness_gate(self):
        chosen = select([result(Config(), 10, 99), result(Config(), 9.6, 50), result(Config(), 8, 10)])
        self.assertEqual(chosen["rate"], 9.6)
        with self.assertRaises(ValueError):
            sweep(lambda c: {**result(c), "state": str(c)})

    def test_order_and_late_are_checked(self):
        db = Database()
        article = dict(_id="a", late_arrival=False, bronze_reference="bronze/x#0",
                       silver_manifest="silver/stream/y.manifest.json")
        db["catalog"] = db["extracted"] = Collection([article])
        db.revisions = Collection([dict(_id=1, upserts={"catalog": [article]}, deletes={}, source="stream")])
        rows = [{"article_key": "a"}]
        self.assertEqual(logical_state(db, rows)["changes"]["count"], 1)
        with self.assertRaises(ValueError):
            logical_state(db, [{"article_key": "out-of-order"}])
        article["late_arrival"] = True
        with self.assertRaises(ValueError):
            logical_state(db, rows)
