"""Offline checks of the archived final configuration. Never launch a benchmark."""
import json
import unittest
from pathlib import Path

from scripts.phase1_final import DEST, TOTAL, EXPECTED, LAYERS, limits, overlaps


class FinalConfirmation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pair = json.loads((DEST/"pair.json").read_bytes())
        cls.runs = [json.loads((DEST/f"run{i}.json").read_bytes()) for i in (1,2)]

    def test_contract(self):
        self.assertTrue(self.pair["valid"])
        self.assertEqual(len(self.pair["runs"]),2)
        for i,r in enumerate(self.runs,1):
            self.assertEqual((r["run"],r["status"],r["rf"],r["datanodes"],r["codec"]),
                             (i,"ok",2,3,"ORC Snappy"))
            self.assertEqual(r["output"],dict(rows=TOTAL,sha256=EXPECTED))
            self.assertEqual(r["metrics"]["completed"],3211)
            self.assertEqual(set(r["layers"]),set(LAYERS))

    def test_compaction(self):
        for r in self.runs:
            b = r["layers"]["bronze"]
            c = b["compaction"]
            self.assertEqual(c["before_files"],b["history"]["files"]+b["append"]["files"])
            self.assertEqual(c["after_files"],b["files"])
            self.assertLess(b["files"],c["before_files"])
            self.assertEqual(c["before"]["logical_bytes"],c["read_bytes"])
            self.assertEqual(c["write_bytes"],b["logical_bytes"])
            self.assertEqual(c["validation_bytes"],c["write_bytes"])
            for step in ("source","validation"):
                self.assertEqual(c[step]["sha256"],EXPECTED)
                self.assertEqual(c[step]["rows"],TOTAL)

    def test_reads(self):
        for r in self.runs:
            for layer,s in r["layers"].items():
                self.assertEqual(s["physical_bytes"],2*s["logical_bytes"])
                self.assertEqual(s["full"]["bytes"],s["logical_bytes"])
                self.assertEqual(s["full"]["files_read"],s["files"])
                self.assertEqual(s["full"]["sha256"],EXPECTED)
                self.assertEqual((s["history"]["rows"],s["append"]["rows"]),(13940,3211))
                if layer!="bronze":
                    window = s["window"]
                    self.assertEqual(window["rows"],409 if layer=="stream" else 12487)
                    self.assertEqual(window["sha256"],s["expected_window"]["sha256"])
                    self.assertEqual(set(window["attempts"]),{k for k in s["full"]["attempts"]
                                                              if overlaps(k,*limits(s["hours"]))})
                    self.assertEqual(window["bytes"],sum(v[-1]["size"] for v in window["attempts"].values()))

    def test_outage(self):
        for r in self.runs:
            f=r["fault"]
            self.assertIn(f["victim_addr"],f["death_log"])
            for phase in ("pre","after"):
                for b in f[phase]["blocks"].values():
                    self.assertEqual(len(set(b["locations"])),2)
            for phase in ("immediate","confirmed","recovered"):
                for layer,m in f[phase].items():
                    self.assertEqual(m["files"],r["layers"][layer]["files"])
                    self.assertEqual(m["intact"],m["sha256"]==EXPECTED and m["rows"]==TOTAL)
                    for logs in m["attempts"].values():
                        self.assertLessEqual(len(logs),3)
                        for prev,current in zip(logs,logs[1:]):
                            if prev["target"]:
                                self.assertIn(prev["target"],current["excluded"])
                    if phase=="recovered":
                        self.assertTrue(m["intact"])
