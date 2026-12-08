import math
from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from role_screen import unpaired_gain


class BackfillScreen(unittest.TestCase):
    def test_constant_series_preserve_consistent_gain(self):
        result=unpaired_gain([100]*5,[80]*5,draws=500)
        self.assertAlmostEqual(result['gain_fraction'],.2)
        for bound in result['unpaired_bootstrap_95_interval']:self.assertAlmostEqual(bound,.2)

    def test_rejects_incomplete_or_invalid_samples(self):
        base=[100]*5
        with self.assertRaises(ValueError):unpaired_gain(base,[90]*4)
        for value in (0,math.nan,math.inf):
            candidate=list(base);candidate[0]=value
            with self.assertRaises(ValueError):unpaired_gain(base,candidate)


if __name__=='__main__':unittest.main()
