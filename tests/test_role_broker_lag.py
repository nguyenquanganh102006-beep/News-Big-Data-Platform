import unittest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from broker_lag import analyze


class LagTest(unittest.TestCase):
    def setUp(self):
        self.timing = dict(start=10, sent=[10, 11, 13])
        self.rows = [dict(article_key=i, scheduled=10+i, sent=t, ready=r)
                     for i,(t,r) in enumerate(zip(self.timing["sent"], [11,13,13]))]
        self.pubs = [dict(at=11, rows=1), dict(at=13, rows=3)]

    def test_window_excludes_exact_boundary_and_simultaneous_departures(self):
        summary = analyze(self.rows,self.pubs,self.timing,1)
        self.assertEqual([summary[k] for k in ("unsent_at_end","awaiting_publication_at_end",
                                              "published_at_end","peak_total","tail_s")], [1,1,1,2,0])

    def test_bad_catalog(self):
        self.pubs[0]["rows"] = 0
        with self.assertRaises(ValueError):
            analyze(self.rows,self.pubs,self.timing,1)

    def test_missing_publication(self):
        with self.assertRaises(ValueError):
            analyze(self.rows,self.pubs[1:],self.timing,1)

    def test_impossible_timing(self):
        self.rows[-1]["ready"] = 12
        with self.assertRaises(ValueError):
            analyze(self.rows,self.pubs,self.timing,1)
