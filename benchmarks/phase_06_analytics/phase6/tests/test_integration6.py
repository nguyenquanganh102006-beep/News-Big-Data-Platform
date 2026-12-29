from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace
import unittest

import polars as pl
from phase6.integration import AnalyticsService, PATHS, PAGES, page


MARK="2026-12-01T10:17:29.756800+00:00"
META=dict(id="review-only",size="S",watermark=MARK,synthetic=False,synthetic_event_fraction=0)


class Reader:
    key="g1"
    active=False

    @contextmanager
    def pin(self):
        self.active=True
        try:
            yield SimpleNamespace(key=self.key)
        finally:
            self.active=False

    def get_watermark(self):
        assert self.active
        return MARK

    def read_table(self,name):
        assert self.active
        return self.frames[name]


class ServiceTests(unittest.TestCase):
    def setUp(self):
        schemas=json.loads(Path("phase6/data/manifest.json").read_bytes())["schemas"]
        t=datetime(2026,11,30,19,tzinfo=timezone.utc)
        types={"String":pl.String,"Int64":pl.Int64,"Float64":pl.Float64}
        def table(name,rows):
            return pl.from_dicts(rows,schema={k:types.get(v,pl.Datetime(time_zone="UTC"))
                                for k,v in schemas[name].items()})
        self.reader=Reader()
        self.reader.frames=dict(
            events=table("events",[
                dict(event_id="a",country="Vietnam",city="Hà Nội",country_method="publisher_default",
                     vehicles_involved='["car"]',total_fatalities=1,first_published_at=t,article_count=2),
                dict(event_id="b",country="Vietnam",vehicles_involved="[]",total_fatalities=0,
                     total_injuries=0,first_published_at=t,article_count=1)]),
            articles=table("articles",[
                dict(article_key=k,source=s,language=g,title="Tai nạn",extraction_payload="{}")
                for k,s,g in [("1","x","en"),("2","y","vi"),("3","z","vi")]]),
            links=table("links",[dict(event_id=e,article_key=k) for e,k in zip("aab","123")]),
            catalog=pl.DataFrame({"is_duplicate":[False,True],"accident_label":["accident","uncertain"]}),
            reviews=pl.DataFrame())
        self.service=AnalyticsService(self.reader,META)

    def test_routes(self):
        self.assertEqual(len(PATHS),11)
        self.assertEqual(len(PAGES),8)
        for name in PAGES:
            for card in page(self.service,name).values():
                self.assertIn("coverage",card)
                self.assertTrue(card["limitations"])
                self.assertEqual(card["total_records"]-card["known_records"],card["missing_records"])
        self.assertEqual(len(self.service.get("/events/a")["result"]["members"]),2)
        with self.assertRaises(KeyError):
            self.service.get("/events/missing")

    def test_search(self):
        def search(**params):
            return [r["event_id"] for r in self.service.get("/events/search",**params)["result"]]
        self.assertEqual(search(start="2026-12-01",offset=1,limit=1),["b"])
        self.assertEqual(search(start="2026-12-01",timezone="UTC"),[])
        self.assertEqual(search(term="TAI NAN",fold=True,vehicle="car",fatal_min=1),["a"])
        self.assertEqual(search(source="x",language="vi"),[])
        self.assertEqual(search(casualty="confirmed_zero"),["b"])
        self.assertEqual(search(casualty="missing"),["a"])
        with self.assertRaises(ValueError):
            search(limit=-1)
        with self.assertRaises(ValueError):
            self.service.get("/analytics/pipeline",country="Vietnam")

    def test_envelope(self):
        card=self.service.get("/analytics/overview",source="x")
        self.assertEqual(card["result"]["events"],1)
        self.assertIsNone(card["result"]["total_injuries"])
        self.assertTrue(any("NULL" in s for s in card["limitations"]))
        self.assertIsNone(self.service.get("/analytics/overview",country="Absent")["coverage"])

    def test_generation_and_synthetic_gate(self):
        for attrs in (dict(estimated=True),dict(synthetic=True),dict(size="M"),
                      dict(watermark="2026-01-01T00:00:00+00:00")):
            with self.assertRaises(ValueError):
                AnalyticsService(self.reader,META|attrs)
        self.reader.key="g2"
        with self.assertRaises(RuntimeError):
            self.service.get("/analytics/overview")
