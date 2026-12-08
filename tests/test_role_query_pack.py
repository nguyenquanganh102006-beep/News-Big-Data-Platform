import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import duckdb
import pandas as pd

from benchmark.roles.query_pack import prepare, results, logical_result


class QueryPackTests(unittest.TestCase):
    def test_cross_backend_integer_aggregates_are_exact(self):
        value=2**62+1
        self.assertEqual(logical_result([(Decimal(value),None,Decimal(0),'')]),
                         [[value,None,0,'']])
        for value in ('0.1','NaN','Infinity'):
            with self.assertRaises(ValueError):logical_result([(Decimal(value),)])

    def test_local_dates_null_casualties_and_evidence_survive_materialization(self):
        # UTC month boundary must be the next day/month on the dashboard.
        snapshot = {
            'events': pd.DataFrame([
                {'event_id': 'a', 'first_published_at': '2026-02-28T19:00:00Z',
                 'total_fatalities': None, 'total_injuries': None, 'country': 'VN'},
                {'event_id': 'b', 'first_published_at': '2026-03-01T02:00:00Z',
                 'total_fatalities': 0, 'total_injuries': 2, 'country': None},
            ]),
            'articles': pd.DataFrame([
                {'article_key': 'x', 'source': 'source', 'title': 'title',
                 'published_at': '2026-02-28T19:00:00Z'},
                {'article_key': 'y', 'source': 'source', 'title': 'title two',
                 'published_at': '2026-03-01T02:00:00Z'},
            ]),
            'links': pd.DataFrame([{'article_key': 'x', 'event_id': 'a'}]),
            'reviews': pd.DataFrame([{'article_key': 'y', 'status': 'pending'}]),
        }
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / 'query.duckdb'
            with patch('dashboard.data.read_dashboard_database', return_value=snapshot):
                report = prepare(Path(directory) / 'source.duckdb', destination)
                with self.assertRaises(AssertionError):
                    prepare(Path(directory) / 'source.duckdb', destination)
            with duckdb.connect(str(destination)) as connection:
                actual = results(connection)
            self.assertEqual(actual['overview'], [[2, 0, 2, 1, 1, 1]])
            self.assertEqual(actual['daily'], [['2026-03-01', 2, 0, 2, 1, 1]])
            self.assertEqual(actual['monthly'], [['2026-03-01', 2, 0, 2, 1, 1]])
            self.assertEqual(actual['pending_review_status'], [['pending', 1]])
            self.assertEqual(actual['source_evidence'], [['source', 2]])
            self.assertEqual(actual['event_evidence'][1], ['b', 0, None, None])
            self.assertIn('pending entries only', report['scope'])
            self.assertEqual(report['rows']['event_articles'], 1)


if __name__ == '__main__':
    unittest.main()
