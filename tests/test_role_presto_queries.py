from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from presto_probe import compare
from presto_queries import Presto, stage, render, literal
from query_pack import DDL


class TestPrestoQueries(unittest.TestCase):
    def test_render(self):
        self.assertEqual(render("SELECT ?, ?, ?", ["a'b", None, 0]), "SELECT 'a''b', NULL, 0")
        self.assertEqual(literal(datetime(2026, 1, 1, 7, tzinfo=timezone(timedelta(hours=7)))),
                         "'2026-01-01 00:00:00+00:00'")
        with self.assertRaises(ValueError):
            literal(datetime(2026, 1, 1))
        with self.assertRaises(ValueError):
            render("SELECT ?", [])

    def test_pages(self):
        server = Presto("p5_" + "e"*32)
        self.addCleanup(server.close)
        server.client.post = Mock()
        server.client.get = Mock()
        server.client.post.return_value.json.return_value = {
            "data": [[None]], "nextUri": "http://node:8080/v1/statement/q/2?x=1"}
        server.client.get.return_value.json.return_value = {
            "stats": {"state": "FINISHED"}, "data": [[3]]}
        self.assertEqual(server.query("SELECT 3"), [[None], [3]])
        self.assertEqual(server.client.get.call_args.args[0],
                         "http://serving-presto:8080/v1/statement/q/2?x=1")
        for payload, error in [({"error": {"message": "bad"}}, ValueError),
                               ({"nextUri": "/unexpected"}, ValueError),
                               ({"data": [[3]]}, RuntimeError)]:
            server.client.post.return_value.json.return_value = payload
            with self.assertRaises(error):
                server.query("SELECT 3")

    def test_translated_queries_and_order(self):
        # Execute generated SQL locally to test translation independent of the Presto service.
        with duckdb.connect() as db, duckdb.connect() as dest:
            db.execute("SET TimeZone='UTC'")
            db.execute(DDL)
            db.execute("""INSERT INTO events VALUES
                ('e', NULL, NULL, 0, 'VN', NULL, NULL, NULL, NULL, '2026-01-02', '2026-01-01');
                INSERT INTO articles VALUES
                ('a','x','Tai nạn O''Connor','2026-01-02 12:00:00+00'),
                ('b','y','CRASH','2026-01-02 12:00:00.001+00');
                INSERT INTO event_articles VALUES ('a','e'),('b','e')""")
            server = Mock(schema="p5_" + "a"*32)
            server.client.headers = {}
            def query(sql):
                if sql.startswith("CREATE SCHEMA"):
                    return []
                return dest.execute(sql).fetchall()
            server.query.side_effect = query
            self.assertEqual(stage(db, server)["match_reviews"]["rows"], 0)
            results = compare(db, server)
            self.assertEqual(len(results), 14)
            for key in ["title_search_0", "title_search_1"]:
                self.assertEqual(results[key]["rows"], 1)
            server.query.side_effect = lambda sql: query(sql)[::-1]
            with self.assertRaisesRegex(ValueError, "order"):
                compare(db, server)
