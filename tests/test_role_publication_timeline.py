import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from live_comparison_summary import check_publications


class PublicationTimelineTests(unittest.TestCase):
    def test_multiple_first_appearances_and_final_republication(self):
        visibility = [dict(sent=1, ready=3), dict(sent=2, ready=3), dict(sent=4, ready=9)]
        publications = [dict(at=3, rows=2), dict(at=9, rows=3), dict(at=10, rows=3)]
        self.assertEqual(check_publications(visibility, publications, 3)['largest_publication_gap_s'], 6)

    def test_unmatched_timestamp_wrong_count_and_clock_regression_fail(self):
        visibility = [dict(sent=1, ready=3), dict(sent=2, ready=4)]
        for publications in [
            [dict(at=3, rows=1), dict(at=5, rows=1)],
            [dict(at=3, rows=2), dict(at=4, rows=2)],
            [dict(at=4, rows=1), dict(at=3, rows=2)],
            [dict(at=3, rows=1)],
        ]:
            with self.assertRaises(ValueError):
                check_publications(visibility, publications, 2)
