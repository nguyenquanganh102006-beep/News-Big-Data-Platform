import csv
import tempfile
from pathlib import Path
import unittest
import xml.etree.ElementTree as ET

from phase6.benchmark import monitor, resume, summary


class SummaryTest(unittest.TestCase):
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
