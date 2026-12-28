"""Offline contract tests and small real-engine integration checks. Never start services."""
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl

from phase6.benchmark.execution import query, run_cell, schedule
from phase6.benchmark.workloads import cells, matrix, pilot_keys
from phase6.datasets import ROOT, locations
from phase6.engines import create
from phase6.synchronization.changes import ChangeSet
from phase6.synchronization.source import now


class Execution(unittest.TestCase):
    def test_schedule_and_budget(self):
        rows=list(matrix())
        self.assertEqual(sum(r["restarts"] for r in rows if r["stage"]!="stress"),170)
        self.assertEqual(len(pilot_keys("AN0")),3)
        self.assertEqual([r["engine"] for r in rows if r["operation"]=="provision_only"],["AN0","AN4"])
        self.assertEqual(locations("S")[0],ROOT/"S")
        self.assertNotEqual(locations("M")[0],ROOT/"M")
        self.assertNotEqual(locations("M","gold"),locations("M","e2e"))

    def test_resume_checks_raw(self):
        from phase6.benchmark import resume
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            row=dict(status="PASS",run_key="k",run_id="original")
            resume.atomic(folder/"k/original.json",row)
            self.assertTrue(resume.done(folder,"k"))
            resume.atomic(folder/"k/original.json",dict(row,status="FAIL"))
            with self.assertRaises(ValueError):
                resume.done(folder,"k")

    def test_pilot_gate(self):
        from phase6.benchmark import pilot, resume
        from phase6.benchmark.launch import approval
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            resume.lock(folder,dict(approval="old"))
            with self.assertRaisesRegex(ValueError,"Matrix"):
                pilot.forecast(folder)
            resume.lock(folder/"fresh",dict(approval=approval()))
            with self.assertRaises(FileNotFoundError):
                pilot.forecast(folder/"fresh")

    def test_params_and_pin(self):
        from contextlib import nullcontext
        class Reader:
            pin = nullcontext
            def execute_query(self, q, p):
                return [p]
            def get_watermark(self):
                return "pinned"
        p={"country":"Vietnam","start":"2026-09-10","source":"site"}
        self.assertEqual(query(Reader(),"Q7",p,{}),([p],"pinned"))
        self.assertEqual(query(Reader(),"AQ6.H1",[p],{}),([p],"pinned"))


class MemoryLog:
    """Standalone trace driver for fixture tests only, never wired into the launcher."""
    transfer_bytes=0
    def commit(self, frames, full=False, action=None):
        stamp=now()
        if full:
            self.index=0
        else:
            self.index+=1
            self.delta=ChangeSet.between(self.frames,frames,self.index,action).project(frames)
        self.frames=frames
        return dict(commit=stamp)
    def read(self,incremental=False):
        return self.delta if incremental else self.frames
    def usage(self):
        return {}


@unittest.skipUnless((ROOT/"S/events.parquet").is_file(),"Local S not installed")
class OfflineAdapters(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from phase6.v2.updates import target_event
        e=pl.read_parquet(ROOT/"S/events.parquet")
        a=target_event(e)
        cls.frames={"events":e.filter(event_id=a["event_id"])}
        for table in ("articles","links","extracted","reviews","catalog"):
            cls.frames[table]=(pl.scan_parquet(ROOT/f"S/{table}.parquet")
                               .filter(article_key=a["anchor_article_key"]).collect())

    def test_dashboard_classes(self):
        for name in ("AN1","AN2"):
            with self.subTest(engine=name):
                cell=next(c for c in cells("pilot",name) if c["scenario"]=="warm")
                record=dict(cell,samples=[],updates=[],plans={},watermark="initial")
                record["requests"]=50
                engine=create(name)
                engine.initialize()
                try:
                    run_cell(engine,self.frames,record)
                    self.assertEqual(record["metrics"]["successful"],50)
                    self.assertEqual(len(record["per_query"]),10)
                finally:
                    engine.cleanup()

    def test_mixed_revisions(self):
        for name in ("AN1","AN2"):
            with self.subTest(engine=name):
                cell=next(c for c in cells("official",name) if c["scenario"]=="read_write")
                self.assertEqual(schedule(cell,self.frames),schedule(cell,self.frames))
                record=dict(cell,samples=[],updates=[],plans={},watermark="initial")
                engine=create(name)
                engine.initialize()
                try:
                    run_cell(engine,self.frames,record,MemoryLog())
                    self.assertEqual(record["metrics"]["successful"],120)
                    self.assertEqual(len(record["updates"]),12)
                finally:
                    engine.cleanup()
