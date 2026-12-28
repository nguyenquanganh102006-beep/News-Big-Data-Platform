from datetime import datetime, timezone
import unittest

import polars as pl

from phase6.time_kpi import run


class KPIs(unittest.TestCase):
    def setUp(self):
        times = [datetime(2026, m, d, 8, tzinfo=timezone.utc)
                 for m, d in [(2, 14), (2, 15), (2, 18), (11, 29), (12, 1)]]
        self.events = pl.DataFrame({
            "event_id": list("abcde"), "first_published_at": times,
            "time_occurred": [None]*5,
            "incident_date": ["2026-02-14", "2026-02-15", "2026-02-18", None, "2026-12-01"],
            "country": ["Vietnam"]*4 + ["Canada"],
            "country_method": ["direct", "direct", "publisher_default", "direct", "direct"],
            "total_fatalities": [2, None, 0, 0, None], "total_injuries": [None, 2, 1, 0, None],
        }, schema_overrides={"time_occurred": pl.Datetime(time_zone="UTC")})
        self.articles = pl.DataFrame({"article_key": ["x"], "extraction_payload": ['{"incident_time_text":"at 3pm"}']})
        self.links = pl.DataFrame({"event_id": ["a"], "article_key": ["x"]})
        self.data = run(self.events, self.articles, self.links)

    def test_aggregates(self):
        for key, value in (("A2", 2), ("A3", 3)):
            row = self.data[key]["rows"][0]
            self.assertEqual((row["total"], row["known"], row["missing"]), (value, 3, 2))
        self.assertEqual([r["events"] for r in self.data["A4"]["rows"]], [3, 1, 1])
        self.assertEqual([r["events"] for r in self.data["E2"]["rows"]], [1]*5)
        self.assertAlmostEqual(self.data["E4"]["rows"][0]["mean"], 2/3)
        self.assertAlmostEqual(self.data["E4"]["rows"][0]["p95"], 1.8)

    def test_time(self):
        self.assertIsNone(self.data["A5"]["rows"][0]["delta_pct"])
        self.assertIsNone(self.data["B2"]["rows"][4]["total_injuries"])
        self.assertEqual(self.data["B3"]["status"], "BLOCKED")
        self.assertEqual(self.data["B4"]["rows"][-1]["events"], 2)
        self.assertEqual(self.data["B6"]["rows"][1]["events"], 2)
        self.assertEqual(self.data["B6"]["rows"][1]["events_per_day"], 2/9)

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            run(pl.concat([self.events, self.events]), self.articles, self.links)
