"""Tiny real engine integrations under the light-test guard. No Docker or production datasets."""
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import polars as pl

from phase6.engines import create
from phase6.engines.performance import requests,reference_query,query
from phase6.engines.native import micros
from phase6.engines.execution_matrix import matrix
from phase6.v2.calendar import utc
from phase6.integration import AnalyticsService
from phase6.tests import test_integration6 as api
from phase6.validation import compare


def fixture():
    case=api.ServiceTests()
    case.setUp()
    frames=case.reader.frames
    frames["reviews"]=pl.DataFrame(schema={"article_key":pl.String,"status":pl.String})
    frames["catalog"]=frames["catalog"].with_columns(
        pl.Series("article_key",["1","2"]),pl.lit(None,dtype=pl.Datetime(time_zone="UTC")).alias("pub_date"))
    frames["extracted"]=pl.DataFrame(schema={"article_key":pl.String,"review_reasons":pl.List(pl.String)})
    return frames,case.service


class QueryTests(unittest.TestCase):
    def test_remote_statement_generation_only(self):
        snap=SimpleNamespace(key="fixture")
        for name in ("AN3","AN4"):
            engine=create(name)
            with patch.object(engine,"_query",return_value=[]) as call:
                params=dict(mark=api.MARK,term="a'b",country="Vietnam",source="abc",offset=2,limit=10)
                query(engine,snap,"Q7",params)
                sql,args=call.call_args.args
                self.assertNotIn("a'b",sql)
                self.assertIn(" IN (SELECT ",sql)
                self.assertIn("ORDER BY",sql)
                if name=="AN3":
                    self.assertEqual(sql.count(" FINAL "),2)
                    self.assertIn("{v1:Int64}",sql)
                    self.assertEqual(args["v1"],micros(utc(api.MARK)))
                    self.assertIn("a'b",args.values())
                    self.assertTrue(sql.endswith("LIMIT 10 OFFSET 2"))
                else:
                    self.assertEqual(args,["Vietnam",micros(utc(api.MARK)),"abc","a'b"])
                    self.assertEqual(sql.count("?"),len(args))
                    self.assertTrue(sql.endswith("OFFSET 2 LIMIT 10"))
                engine.explain()
                prefix="EXPLAIN ANALYZE " if name=="AN4" else "EXPLAIN "
                self.assertEqual(call.call_args.args,(prefix+sql,args))

    def test_execution_matrix(self):
        pairs=[(row["engine"],row["query"]) for row in matrix()]
        self.assertEqual(len(pairs),205)
        self.assertEqual(len(set(pairs)),205)
        self.assertNotIn(("AN0","AQ2.B3"),pairs)
        self.assertNotIn(("AN0","AQ3.C7"),pairs)

    def test_real_local_adapters(self):
        frames,expected=fixture()
        cases=requests(frames)
        self.assertEqual(cases,requests(frames))
        self.assertEqual(len(cases),18)
        for name in ("AN1","AN2"):
            engine=create(name)
            engine.initialize()
            self.addCleanup(engine.cleanup)
            engine.prepare_dataset(frames,api.MARK)
            service=AnalyticsService(engine,api.META)
            expected.key=expected.engine.key=service.key
            with patch.object(engine,"read_table",side_effect=AssertionError("unexpected table scan")):
                for qid,args in cases:
                    with self.subTest(engine=name,qid=qid,args=args):
                        ref=reference_query(frames,qid,args)
                        rows=engine.execute_query(qid,args)
                        self.assertTrue(compare(ref,rows,ordered=True),(ref,rows))
                        self.assertTrue(engine.explain())
                for route in api.PATHS:
                    if route=="/analytics/crawl":
                        continue
                    path=route.replace("{event_id}","a")
                    with self.subTest(engine=name,path=path):
                        self.assertEqual(service.get(path),expected.get(path))
                for args in [dict(vehicle="car",language="vi",fatal_min=1,term="tai nan",fold=True),
                             dict(source="x",language="vi"),dict(source="x",language="en"),
                             dict(country="Vietnam",city="Hà Nội"),dict(offset=1,limit=1),
                             dict(term="%' OR 1=1 --"),dict(casualty="missing"),dict(casualty="confirmed_zero")]:
                    with self.subTest(engine=name,args=args):
                        self.assertEqual(service.get("/events/search",**args),expected.get("/events/search",**args))
                with self.assertRaises(ValueError):
                    service.get("/events/search",source={"$ne":"x"})
