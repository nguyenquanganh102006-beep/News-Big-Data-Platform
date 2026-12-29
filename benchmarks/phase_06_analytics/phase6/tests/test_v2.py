from datetime import date,datetime,timedelta,timezone
import json
from pathlib import Path
import unittest

import polars as pl

from phase6.v2 import catalog, expected, ROOT, transitions, summarize
from phase6.v2.calendar import compare,periods,time_series,utc,normalized
from phase6.v2.updates import ACTIONS,EXTRA_ID


class CalendarTest(unittest.TestCase):
    def test_midnight_leap_and_year(self):
        start = utc("2024-03-01T00:00:00+07:00")
        (a,b),(c,d)=periods(start,"day","complete")
        self.assertEqual(a,utc("2024-02-29T00:00:00+07:00"))
        self.assertEqual((a,b),(d,start))
        self.assertEqual(a-c,timedelta(days=1))
        (a,b),_=periods("2024-01-01T01:00:00+07:00","week","complete")
        self.assertEqual(a,utc("2023-12-25T00:00:00+07:00"))
        self.assertEqual(b,utc("2024-01-01T00:00:00+07:00"))
        (a,b),(c,d)=periods("2024-03-31T19:00:00+07:00","month","elapsed")
        self.assertEqual(b-a,d-c)
        self.assertEqual(d-c,timedelta(days=29))
        with self.assertRaises(ValueError):
            utc("2024-01-01T12:00:00")

    def test_partial_window_and_coverage(self):
        mark=utc("2024-02-29T02:00:00Z")
        frame=pl.DataFrame(dict(event_id=list("abcde"),incident_date=["2024-02-27"]*5,
            first_published_at=[mark-timedelta(hours=8),mark-timedelta(hours=25),mark,
                                mark+timedelta(seconds=1),None],
            total_fatalities=[4,0,1,1,1],total_injuries=[None,3,2,3,4]))
        rows=compare(frame,mark)
        self.assertEqual(len(rows),18)
        r=next(r for r in rows if r["grain"]=="day" and r["mode"]=="elapsed"
               and r["metric"]=="total_fatalities")
        self.assertEqual((r["current"],r["previous"],r["delta_pct"]),(4,0,None))
        self.assertEqual((r["current_observed_days"],r["current_total_injuries_coverage"]),(1,0))
        counts,_ = time_series(frame,mark)
        dates={(r["axis"],r["start"]):r["events"] for r in counts if r["grain"]=="day"}
        self.assertEqual(dates[("occurred","2024-02-27")],2)
        self.assertEqual(dates[("reported","2024-02-29")],1)
        self.assertEqual(compare(frame,mark,"UTC",["elapsed"])[0]["current"],0)
        no_stamps=frame.with_columns(pl.lit(None).alias("first_published_at"))
        self.assertIsNone(compare(no_stamps,mark)[0]["current_coverage_any"])
        with self.assertRaises(ValueError):
            normalized(pl.DataFrame({"collected_at":[datetime(2026,1,1)]}))
        civil = pl.DataFrame({"incident_date":[date(2024,2,29)]})
        self.assertTrue(civil.equals(normalized(civil)))


class ReferenceTest(unittest.TestCase):
    def test_version_and_checksums(self):
        current = catalog()
        self.assertEqual(len(current),31)
        for key,entry in current.items():
            self.assertEqual(len(expected(key)),entry["expected"]["rows"])
        self.assertEqual({x["status"] for x in json.loads((ROOT/"deferred.json").read_bytes()).values()},
                         {"DEFERRED"})
        self.assertEqual(len(set(current["AQ0"]["features"])),28)
        trace=expected("AQ8")
        self.assertEqual(trace[9]|dict(action="replay"),trace[10])
        self.assertEqual(trace[8]["events"],1496)
        self.assertEqual(trace[8]["articles"],3228)

    def test_updates_and_replay(self):
        t=datetime(2026,1,1,tzinfo=timezone.utc)
        schemas=json.loads(Path("phase6/data/manifest.json").read_bytes())["schemas"]
        types={"String":pl.String,"Int64":pl.Int64,"Float64":pl.Float64}
        def table(name,row):
            return pl.from_dicts([row],schema={
                k:types.get(v,pl.Datetime(time_zone="UTC")) for k,v in schemas[name].items()})
        frames=dict(events=table("events",dict(event_id="A",anchor_article_key="k",
            first_published_at=t,article_count=1,updated_at=t,total_fatalities=1)),
            articles=table("articles",dict(article_key="k",source="news",published_at=t,language="vi",
                flags="[]",vehicles="[]",extraction_payload="{}",fatalities=1)),
            links=table("links",dict(event_id="A",article_key="k",decision="new_event")))
        snapshots=dict(transitions(frames))
        self.assertEqual(tuple(snapshots),ACTIONS)
        rows = [summarize(f) for f in snapshots.values()]
        self.assertEqual([r["events"] for r in rows],[2,2,2,2,2,1,2,2,1,1,1,1])
        self.assertEqual([r["total_fatalities"] for r in rows[:6]],[2,2,4,4,4,3])
        self.assertEqual(rows[9],rows[10])
        self.assertNotEqual(rows[10]["projection"],rows[11]["projection"])
        self.assertNotEqual(rows[2]["by_location"],rows[3]["by_location"])
        self.assertNotEqual(rows[3]["by_date"],rows[4]["by_date"])
        self.assertEqual(rows[8],summarize(frames))
        self.assertNotIn(EXTRA_ID,frames["events"]["event_id"])
