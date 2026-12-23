import sys
from pathlib import Path
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from broker_screen import comparison, compose, screen


class BrokerScreen(unittest.TestCase):
    def test_boundaries(self):
        faster = comparison([100]*5, [85]*5)
        self.assertTrue(faster["meets_15pct"] and faster["clear_paired_gain"])
        self.assertFalse(comparison([100]*5, [110]*5)["regression_over_10pct"])
        self.assertTrue(comparison([100]*5, [111]*5)["regression_over_10pct"])
        self.assertTrue(comparison([100]*5, [115]*5, higher=True)["meets_15pct"])

    def test_noise(self):
        delta = comparison([100]*5, [80,80,80,105,110])
        self.assertTrue(delta["meets_15pct"])
        self.assertFalse(delta["clear_paired_gain"])

    def test_missing_or_invalid(self):
        for vals in ([1]*4, [float("nan")]*5, [0]*5):
            with self.assertRaises(ValueError):
                comparison([1]*5,vals)

    def test_legacy_control_required(self):
        with self.assertRaisesRegex(ValueError,"coverage"):
            screen(dict(profile="regular",trials=dict(kafka=[],redis512=[])))

    def test_control_requires_same_workload(self):
        with patch("broker_screen.screen",side_effect=[
            dict(profile="bulk10",control=None,trial_ids=["a"],common=["abc"]),
            dict(profile="bulk10",control="bulk-128-outstanding-v1",trial_ids=["b"],common=["xyz"])
        ]):
            with self.assertRaisesRegex(ValueError,"differs"):
                compose([{},{}])
