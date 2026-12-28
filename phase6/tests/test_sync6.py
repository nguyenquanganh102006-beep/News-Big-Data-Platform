"""Small, isolated ChangeSet integration checks. No broker or external database."""
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
import json
import unittest

import polars as pl

from phase6.engines import create
from phase6.synchronization.changes import ChangeSet, key
from phase6.synchronization.source import Source
from phase6.tests.test_engines import tiny
from phase6.v2.updates import transitions, ACTIONS


def check_source(test):
    """Use a direct engine test double for Gold, including no-op replay receipts."""
    class Direct:
        direct = True
        revision = 0
        def apply_updates(self, delta):
            self.delta = delta
            self.revision = delta.revision
        def get_watermark(self):
            return str(self.revision)

    s = Source(Direct())
    s.current = tiny()
    changed = s.current | {"events":s.current["events"].with_columns(
        pl.lit(2,dtype=pl.Int64).alias("total_injuries"))}
    s.commit(changed,action="correct")
    test.assertEqual(s.read(incremental=True).upserts["events"]["event_id"].to_list(),["e2"])
    test.assertEqual(s.transfer_bytes,0)
    test.assertEqual(s.commit(changed,action="replay")["upserts"],0)
    test.assertEqual(s.read(incremental=True).upserts,{})
    test.assertEqual(s.engine.revision,2)


def fixture():
    t=datetime(2026,1,1,tzinfo=timezone.utc)
    schemas=json.loads(Path("phase6/data/manifest.json").read_bytes())["schemas"]
    types={"String":pl.String,"Int64":pl.Int64,"Float64":pl.Float64}
    def table(name,**row):
        return pl.from_dicts([row],schema={
            k:types.get(v,pl.Datetime(time_zone="UTC")) for k,v in schemas[name].items()})
    return tiny() | dict(events=table("events",event_id="A",anchor_article_key="a",
        first_published_at=t,article_count=1,updated_at=t,total_fatalities=1),
        articles=table("articles",article_key="a",source="news",published_at=t,language="vi",
            flags="[]",vehicles="[]",extraction_payload="{}",fatalities=1),
        links=table("links",event_id="A",article_key="a",decision="new_event"))


class Incremental(unittest.TestCase):
    def test_trace(self):
        for name in ("AN1","AN2"):
            with self.subTest(engine=name):
                engine=create(name)
                engine.initialize()
                self.addCleanup(engine.cleanup)
                old=fixture()
                engine.prepare_dataset(old,"base")
                first=None
                for i,(action,state) in enumerate(transitions(old),1):
                    delta=ChangeSet.between(old,state,i,action).project(state)
                    self.assertEqual(action,ACTIONS[i-1])
                    if i==1:
                        first=delta
                    if action=="replay":
                        self.assertFalse(delta.upserts or delta.deletes)
                    if action=="merge":
                        self.assertIn("events",delta.deletes)
                    with patch.object(engine,"refresh",side_effect=AssertionError("Unexpected full rebuild")):
                        engine.apply_updates(delta,str(i))
                    for n in ("events","articles","links"):
                        self.assertTrue(state[n].sort(key(n)).equals(engine.read_table(n).sort(key(n))),action)
                    if action=="delete_event":
                        engine.apply_updates(first,"1")
                        self.assertEqual(engine.get_watermark(),str(i))
                        self.assertEqual(engine.read_table("events").height,1)
                    old=state
                gap=ChangeSet.between(old,old,14,"replay")
                with self.assertRaisesRegex(ValueError,"gap"):
                    engine.apply_updates(gap,"14")
                self.assertEqual(engine.get_watermark(),"12")

    def test_relink(self):
        before=tiny()
        new=before|dict(links=before["links"].with_columns(
            pl.when(pl.col("article_key")=="b").then(pl.lit("e2"))
              .otherwise(pl.col("event_id")).alias("event_id")))
        delta=ChangeSet.between(before,new,1,"relink").project(new)
        for n in ("articles","catalog"):
            self.assertEqual(delta.upserts[n]["p_member"].to_list(),["e2"])
        with self.assertRaisesRegex(ValueError,"Replay"):
            ChangeSet.between(before,new,1,"replay")
        with self.assertRaisesRegex(ValueError,"Orphan"):
            ChangeSet.between(before,new|{"events":new["events"].head(1)},1,"delete")

    def test_failed_revision_not_visible(self):
        engine=create("AN1")
        engine.initialize()
        self.addCleanup(engine.cleanup)
        old=tiny()
        engine.prepare_dataset(old,"old")
        state=old|dict(links=old["links"].head(1))
        delta=ChangeSet.between(old,state,1,"unlink").project(state)
        with patch.object(engine,"_write",side_effect=OSError("disk full")),self.assertRaises(OSError):
            engine.apply_updates(delta,"new")
        with self.assertRaises(RuntimeError):
            engine.get_watermark()
