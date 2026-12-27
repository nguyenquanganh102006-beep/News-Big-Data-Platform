"""Ephemeral unit fixtures only. No broker or permanent results."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from importlib.util import find_spec

from phase5 import report
from phase5.plans import suite,tuning


class ReportTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.session = self.root/"results/unit"
        self.profile = self.session/"kafka-durable"
        c = tuning("kafka","durable",4)
        for mode in ("correctness","official"):
            dest = self.profile/mode
            dest.mkdir(parents=True)
            for i,job in enumerate(suite(mode,c)):
                latency = {"p95":1,"p99":2}
                metrics = dict(acked_s=job.repeat or 100,delivered_s=3,published_s=4,
                               delivery_ms=latency,ack_ms=latency,backlog=[[0,1],[1,0]],
                               recovery_s=1,cpu_per_1k=2)
                raw = dict(config=c,isolation="OFFICIAL_ISOLATED",job=job.data(),passed=True,timestamp="2026-01-01T00:00:00+00:00",
                           metrics=metrics,resources={"memory_peak_bytes":1234})
                (dest/f"{i}.json").write_text(json.dumps(raw))

    def test_warmup_and_failed_retry(self):
        gate,values = report.summarize(report.attempts(self.session))
        self.assertTrue(gate["kafka-durable"]["complete"])
        q3 = next(r for r in values if r["family"]=="Q3")
        self.assertEqual(q3["stats"]["acked_s"]["mean"],2)
        q0 = self.profile/"correctness"
        retry = json.loads((q0/"0.json").read_bytes())
        retry.update(passed=False,timestamp="2026-01-02T00:00:00+00:00")
        (q0/"retry.json").write_text(json.dumps(retry))
        gate,values = report.summarize(report.attempts(self.session))
        self.assertFalse(gate["kafka-durable"]["complete"])
        self.assertFalse(any(v["valid"] for v in values))
        with self.assertRaises(ValueError):
            report.render("../unit",self.root)

    @unittest.skipUnless(find_spec("matplotlib"), "Optional host report dependency")
    def test_render(self):
        out = report.render("unit",self.root)
        self.assertEqual(len(list(out.glob("*.png"))),9)
        self.assertTrue((out/"report.md").exists())
        self.assertIn("acked_s",(out/"summary.csv").read_text(encoding="utf8"))
        self.assertIn("memory_peak_bytes",(out/"attempts.csv").read_text(encoding="utf8"))
