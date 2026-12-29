import csv
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from phase6.benchmark import monitor, resume, summary


class SummaryTest(unittest.TestCase):
    def test_scope_excludes_archived_engine_and_interrupted_host_only_run(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(summary.CONFIG, engines=["AN0"]):
            folder = Path(tmp)
            for engine in ("AN0","AN4"):
                key = f"pilot-{engine}-00-1"
                row = dict(run_id=engine,run_key=key,engine=engine,stage="pilot",scenario="warm",
                           users=1,size="S",scope="isolated",rep=1,status="PASS",metrics=dict(p95_ms=1))
                resume.finish(folder,key,row)
                resume.atomic(folder/key/"host-ok.log",dict(run_key=key))
            other = "pilot-AN4-01-1"
            resume.atomic(folder/other/"host-stop.log",dict(run_key=other))
            output = summary.render(folder)
            self.assertEqual([r["engine"] for r in summary.attempts(folder)],["AN0"])
            for name in ("runs.csv","stack.csv","stability.csv","latency.svg"):
                body=(output/name).read_text(encoding="utf8")
                self.assertIn("AN0",body)
                self.assertNotIn("AN4",body)
            self.assertTrue((folder/other/"host-stop.log").exists())

    def test_fixture_only_preserves_failures_and_omits_warmups(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            for idx,(rep,ok,latency) in enumerate([(0,True,900),(1,False,60000),(1,True,2),
                                                   (2,True,4),(3,True,6)]):
                key = f"official-AN0-00-{rep}"
                samples = [dict(qid="AQ1.A1",ms=latency,ok=ok,error=None if ok else "TimeoutError")]
                record = dict(run_id=f"test-{idx}",run_key=key,engine="AN0",stage="official",
                              scenario="scale",users=1,size="S",scope="isolated",rep=rep,
                              status="PASS" if ok else "FAIL",metrics=monitor.summary(samples,1),
                              resources=dict(peak_ram_mib=10,client_cgroup=dict(oom=0)),
                              samples=samples,updates=[dict(sync_ms=9,action="test")])
                resume.finish(folder,key,record)
            output = summary.render(folder)
            def read(name):
                with (output/name).open(encoding="utf8") as stream:
                    return list(csv.DictReader(stream))
            self.assertEqual(len(read("runs.csv")),5)
            self.assertEqual(read("queries.csv")[1]["timeouts"],"1")
            self.assertEqual(read("queries.csv")[2]["p99_ms"],"")
            self.assertEqual(len(read("updates.csv")),5)
            row, = read("stability.csv")
            self.assertEqual((row["valid"],row["failures"],row["p95_ms"]),("3","1","4.0"))
            self.assertEqual(len(list(output.glob("*.svg"))),5)
            for path in output.glob("*.svg"):
                ET.parse(path)
            self.assertEqual(len(list(summary.attempts(folder))),5)

    def test_no_empty_or_partial_charts(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            with self.assertRaises(ValueError):
                summary.render(folder)
            row = dict(run_id="x",run_key="partial",engine="AN0",stage="official",scenario="mixed",
                       users=1,size="S",scope="e2e",rep=1,status="FAIL",error="TimeoutError")
            resume.finish(folder,"partial",row)
            self.assertFalse(list(summary.render(folder).glob("*.svg")))
