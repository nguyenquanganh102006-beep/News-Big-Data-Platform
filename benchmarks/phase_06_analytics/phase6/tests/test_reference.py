import unittest
import json
from xml.etree import ElementTree
import polars as pl
from phase6.inventory import ROOT
from phase6.reference import keywords,select,updates,validate
from phase6.validation import compare,verify


class TestReference(unittest.TestCase):
    def setUp(self):
        self.e=pl.DataFrame(dict(event_id=["A","B"],article_count=[2,1],first_published_at=[1,1],
            vehicles_involved=['["bus","car"]','[]'],total_injuries=[None,0]))
        self.a=pl.DataFrame(dict(article_key=["3","2","1","4"],title=["crash","TAI NẠN","tai nạn","crash"],
            description=[""]*4,source=["z","x","y","y"],language=["en","en","vi","en"]))
        self.l=pl.DataFrame(dict(event_id=["B","A","A"],article_key=["3","2","1"]))
        self.r=pl.DataFrame(dict(article_key=["4"],status=["pending"]))

    def test_search(self):
        row=keywords(self.a,self.l,"tai nan",True,1,1)
        self.assertEqual((row["articles"],row["events"],row["article_page"]),(2,1,["2"]))
        self.assertEqual(keywords(self.a,self.l,"TAI NẠN")["events"],1)
        self.assertEqual(keywords(self.a,self.l,"crash")["events"],1)

    def test_filters(self):
        def keys(**kw):
            return select(self.e,self.a,self.l,kw)["event_id"].to_list()
        self.assertEqual(keys(),["A","B"])
        self.assertEqual(keys(source="x",language="vi"),[])
        self.assertEqual(keys(vehicle="bus",total_injuries=None),["A"])
        self.assertEqual(keys(total_injuries=0),["B"])

    def test_partition(self):
        self.assertEqual(validate(self.e,self.a,self.l,self.r)["members"],3)
        with self.assertRaises(ValueError):
            validate(self.e,self.a,self.l,self.r.with_columns(pl.lit("3").alias("article_key")))

    def test_updates(self):
        steps=updates(self.e,self.a,self.l)["steps"]
        self.assertEqual([s["events"] for s in steps],[1,2,2,1,2,1])
        self.assertEqual([s["members"] for s in steps],[2,3,3,3,3,2])
        self.assertNotEqual(steps[1]["by_source"],steps[2]["by_source"])

    def test_comparison(self):
        self.assertTrue(compare([{"n":1.0},{"n":None}],[{"n":None},{"n":1.0000000001}]))
        for value in (None,0.0,False):
            self.assertFalse(compare([{"n":0}],[{"n":value}]))
        self.assertFalse(compare([{"page":[1,2]}],[{"page":[2,1]}]))

    def test_actual(self):
        verify()
        def result(name):
            return json.loads((ROOT/"results/expected_queries"/(name+".json")).read_text(encoding="utf8"))
        n=result("AQ1.A1")[0]["events"]
        self.assertEqual(n,1496)
        for name in ["AQ3.C1","AQ1.E2","AQ1.A4","AQ4.cross"]:
            self.assertEqual(sum(r["events"] for r in result(name)),n)
        for grain in ["day","week","month","quarter","year"]:
            for axis,count in [("reported",n),("occurred",209)]:
                rows=[r for r in result("AQ2.B2") if r["axis"]==axis and r["grain"]==grain]
                self.assertEqual(sum(r["events"] for r in rows),count)
                if axis=="reported":
                    self.assertEqual(sum(r["total_fatalities"] or 0 for r in rows),767)
                    self.assertEqual(sum(r["total_injuries"] or 0 for r in rows),850)
        for p in (ROOT/"reports/figures").glob("*.svg"):
            ElementTree.parse(p)
