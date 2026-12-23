from pathlib import Path
import sys
import unittest
from datetime import datetime, timedelta, timezone
import tempfile
import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from dashboard_queries import execute, workload
from query_pack import DDL
from spark_query_probe import normalize, export_tables, spark_sql


class DashboardQueries(unittest.TestCase):
    def test_parquet_roundtrip_and_utc_precision(self):
        local = datetime(2026, 1, 1, 2, 0, 0, 123456, tzinfo=timezone(timedelta(hours=7)))
        instant = datetime(2025, 12, 31, 19, 0, 0, 123456)
        self.assertEqual(normalize([(local, None, 0)]), normalize([(instant, None, 0)]))
        with tempfile.TemporaryDirectory() as tmp, duckdb.connect() as db:
            db.execute(DDL)
            db.execute("INSERT INTO articles VALUES ('a',NULL,'Tai nạn',?)", [local])
            db.execute("INSERT INTO event_articles VALUES ('a','e'),('a','e')")
            db.execute("INSERT INTO events(event_id,total_injuries) VALUES ('e',?)", [2**62 + 1])
            db.execute("INSERT INTO match_reviews VALUES ('b','pending')")
            tables = export_tables(db, Path(tmp))
            for name in tables:
                original = db.execute('SELECT * FROM ' + name).fetchall()
                restored = db.execute('SELECT * FROM read_parquet(?)',
                                      [str(Path(tmp) / (name + '.parquet'))]).fetchall()
                self.assertEqual(normalize(original), normalize(restored))
            queries = workload('e')
            translated = {k: (spark_sql(sql), params) for k, (sql, params) in queries.items()}
            self.assertEqual(execute(db, queries), execute(db, translated))

    def test_distinct_reports_missing_reviews_and_literal_search(self):
        with duckdb.connect() as db:
            db.execute(DDL)
            db.execute("""INSERT INTO events(event_id,country,province,total_fatalities)
                          VALUES ('a','VN','X',NULL), ('b','US','X',0)""")
            db.execute("""INSERT INTO articles(article_key,title)
                          VALUES ('x','TAI NẠN 10%_'), ('y','Truck CRASH'), ('z',NULL)""")
            db.execute("INSERT INTO event_articles VALUES ('x','a'),('x','a'),('y','a')")
            db.execute("INSERT INTO match_reviews VALUES ('missing','pending'),('y','closed')")
            rows = execute(db, workload('a', ['tai nạn', 'crash', '%_', "' OR 1=1 --"]))
            self.assertEqual(rows['top_events'], [['a', 2], ['b', 0]])
            self.assertEqual([r[0] for r in rows['event_articles']], ['x', 'y'])
            self.assertEqual(rows['pending_list'], [['missing', None, None, None]])
            self.assertEqual(rows['province_totals'], [
                ['US', None, 'X', 1, 0, None], ['VN', None, 'X', 1, None, None]])
            self.assertEqual([[r[0] for r in rows[f'title_search_{i}']] for i in range(4)],
                             [['x'], ['y'], ['x'], []])
            self.assertEqual(execute(db, workload("' OR 1=1 --"))['event_articles'], [])
