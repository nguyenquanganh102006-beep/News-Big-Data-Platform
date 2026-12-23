from contextlib import contextmanager
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from elastic_titles import Titles, encode, literal
from elastic_probe import parity, validate
from query_pack import DDL


class Index:
    def build(self, rows):
        self.rows = list(rows)
        return {"rows": len(rows)}

    @contextmanager
    def snapshot(self):
        yield list(self.rows)

    def update(self, row, delete=False):
        existing = any(r[0] == row[0] for r in self.rows)
        self.rows = [r for r in self.rows if r[0] != row[0]]
        if not delete:
            self.rows.append(row)
        return {"action": "deleted" if delete else "updated" if existing else "created"}

    def search(self, pit, term=None):
        rows = sorted(sorted(pit, key=lambda r: r[0]), key=lambda r: r[3] or "", reverse=True)
        return [row for row in rows if term is None or term.lower() in (row[1] or "").lower()]


class ElasticTitlesTests(unittest.TestCase):
    def test_literal(self):
        self.assertEqual(literal("NẠN?*\\"), "*nạn\\?\\*\\\\*")
        self.assertIsNone(encode(["a", None, "s", None])["folded"])
        with self.assertRaises(ValueError):
            literal(" ")

    def test_paginated_pit(self):
        client = Titles("w6-" + "a"*32)
        self.addCleanup(client.close)
        def page(i):
            return {"pit_id": str(i), "hits": {"total": {"relation": "eq", "value": 2},
                    "hits": [{"_source": encode([str(i), "crash", None, None]), "sort": [None, str(i), i]}]}}
        client.call = Mock(side_effect=[{"id": "start"}, page(1), page(2), {"succeeded": True}])
        with client.snapshot() as pit:
            self.assertEqual([r[0] for r in client.search(pit, "Crash", size=1)], ["1", "2"])
        self.assertEqual(client.call.call_args.kwargs["json"], {"id": "2"})
        client.call = Mock(side_effect=[page(1), {"pit_id": "2", "hits": {
            "total": {"relation": "eq", "value": 2}, "hits": []}}])
        with self.assertRaises(ValueError):
            client.search(["a"])
        client.call = Mock(side_effect=[page(1), page(1)])
        with self.assertRaisesRegex(ValueError, "Duplicate hit"):
            client.search(["a"])

    def test_snapshot_against_duckdb(self):
        with duckdb.connect() as db:
            db.execute(DDL)
            db.execute("""INSERT INTO articles VALUES ('a','x','Tai nạn',NULL),
                ('b','s','crash ?','2026-01-01 12:00:00+00'), ('z','n',NULL,NULL)""")
            report = parity(db, Index())
            report["setup"] = {"rows": {"articles": 3}}
            validate(report)
            report["changes"][1]["old_snapshot"][0]["actual_sha256"] = "incorrect"
            with self.assertRaises(AssertionError):
                validate(report)
