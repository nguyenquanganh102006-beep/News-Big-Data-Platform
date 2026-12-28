"""Offline fixtures, no DB server or benchmark jobs."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
import unittest

import polars as pl
import yaml

from phase6.engines import ADAPTERS, NATIVE, create
from phase6.engines.base import portable, restore


def tiny():
    now=datetime(2026,12,31,20,1,2,345678,tzinfo=timezone.utc)
    return dict(
        events=pl.DataFrame(dict(event_id=["e1","e2"],first_published_at=[now,now],
            incident_date=["2026-12-30",None],country=["Vietnam",None],country_method=["text_context",None],
            total_fatalities=[None,0],total_injuries=[2,None])),
        articles=pl.DataFrame(dict(article_key=["a","b","c","d"],title=["Tai nạn","CRASH","tai nạn","Tai nạn"],
                                  description=["","","",""],source=["x","y","x","x"])),
        links=pl.DataFrame(dict(article_key=["a","b","c"],event_id=["e1","e1","e2"],
                                decision=["new_event","matched","new_event"])),
        reviews=pl.DataFrame(dict(article_key=["d"],status=["pending"])),
        catalog=pl.DataFrame(dict(article_key=["a","b","c","d"],source=["x","y","x","x"],
                                  language=["vi","en","vi","vi"],is_duplicate=[False]*4,
                                  accident_label=["accident"]*4,pub_date=[now]*4)),
        extracted=pl.DataFrame(dict(article_key=["a","b","c","d"],review_reasons=[["reason"],[],None,[]]))
    )


class Engines(unittest.TestCase):
    def test_scoped_candidates(self):
        for name in ADAPTERS:
            self.assertIsNotNone(create(name))
        self.assertNotIn("AQ2.B3",NATIVE)
        self.assertNotIn("AQ3.C7",NATIVE)

    def test_portable_types(self):
        for frame in tiny().values():
            self.assertTrue(restore(portable(frame).rows(),frame.schema).equals(frame))

    def test_budgets(self):
        cfg=yaml.safe_load(Path("phase6/config/engines.yaml").read_text(encoding="utf8"))
        compose=yaml.safe_load(Path("phase6/docker/compose.yaml").read_text(encoding="utf8"))
        self.assertEqual(set(cfg["engines"]),set(ADAPTERS))
        for name,spec in cfg["engines"].items():
            override=Path(f"phase6/docker/{name}.yaml")
            updates=yaml.safe_load(override.read_text())["services"] if override.exists() else {}
            for mode in ("isolated","e2e"):
                cpu=ram=0
                for service in spec[mode]:
                    limits=cfg["services"][service]|spec.get("override",{}).get(service,{})
                    cpu+=limits["cpu"]
                    ram+=limits["ram_mib"]
                    c=compose["services"][service]|updates.get(service,{})
                    self.assertEqual(c["cpus"],limits["cpu"])
                    self.assertEqual(c["mem_limit"],str(limits["ram_mib"])+"m")
                    self.assertEqual(c["mem_limit"],c["memswap_limit"])
                    self.assertNotIn("ports",c)
                self.assertLessEqual(cpu,8)
                self.assertLessEqual(ram,5120)

    def test_local_contract_and_atomic_refresh(self):
        for name in ("AN1","AN2"):
            with self.subTest(name=name):
                e=create(name)
                e.initialize()
                try:
                    tables=tiny()
                    e.prepare_dataset(tables,"v1")
                    for table,frame in tables.items():
                        key="event_id" if table=="events" else "article_key"
                        self.assertTrue(e.read_table(table).sort(key).equals(frame.sort(key)))
                    self.assertEqual(e.execute_query("AQ1.A1",{}),[dict(events=2)])
                    self.assertEqual(e.execute_query("AQ1.A2",{})[0]["total"],0)
                    self.assertEqual(e.execute_query("AQ1.A3",{})[0]["known"],1)
                    self.assertEqual(e.execute_query("AQ6.H1",{})[2]["articles"],3)
                    series=e.execute_query("AQ2.B1",{"timezone":"Asia/Ho_Chi_Minh"})
                    dates={r["axis"]:r["start"] for r in series if r["grain"]=="day"}
                    self.assertEqual(dates,dict(reported="2027-01-01",occurred="2026-12-30"))
                    with self.assertRaises(NotImplementedError):
                        e.execute_query("AQ3.C7",{})
                    modified=tables|dict(events=tables["events"].with_columns(
                        pl.lit(3,dtype=pl.Int64).alias("total_fatalities")))
                    with e.pin(), ThreadPoolExecutor(max_workers=1) as pool:
                        pool.submit(e.apply_updates,modified,"v2").result()
                        self.assertEqual(e.get_watermark(),"v1")
                        self.assertEqual(e.execute_query("AQ1.A2",{})[0]["total"],0)
                    self.assertEqual(e.get_watermark(),"v2")
                    e.apply_updates(modified,"v2")
                    self.assertEqual(e.execute_query("AQ1.A2",{})[0]["total"],6)
                    with self.assertRaises(ValueError):
                        e.refresh({},"v3")
                    self.assertEqual(e.get_watermark(),"v2")
                    self.assertTrue(e.explain())
                    self.assertGreater(e.measure_resources()["snapshot_bytes"],0)
                finally:
                    e.cleanup()
