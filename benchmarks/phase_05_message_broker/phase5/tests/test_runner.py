import tempfile
import unittest
from pathlib import Path
from collections import Counter

from phase5.plans import PROFILES, suite, tuning
from phase5.run_benchmark import save, gate, load_rows, freeze
from phase5.workloads import verify_prefix
from phase5.delivery import Dataset, Ledger


class Runner(unittest.TestCase):
    def test_matrix(self):
        self.assertEqual(sum(map(len,PROFILES.values())),6)
        for broker,profiles in PROFILES.items():
            for profile in profiles:
                for cpu in (2,4,6):
                    c = tuning(broker,profile,cpu)
                    self.assertEqual(c["client_cpu"]+cpu,8)
                    jobs = list(suite("official",c))
                    self.assertEqual(len(set(jobs)),76)
                    self.assertEqual(Counter(j.family for j in jobs),
                                     dict(Q1=12,Q2=8,Q3=20,Q4=4,Q5=20,Q6=12))
                    self.assertEqual(len([j for j in jobs if j.repeat==0]),16)
                    self.assertEqual(len(list(suite("correctness",c))),3)
        with self.assertRaises(ValueError):
            tuning("rabbitmq","baseline",4)

    def test_gate_and_lock(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            meta = dict(signature="test",deployment={},isolation="OFFICIAL_ISOLATED")
            for cpu in (2,4,6):
                config = tuning("kafka","durable",cpu)
                for job in suite("pilot",config):
                    row = dict(meta,timestamp="unit",job=job.data(),config=config,
                               passed=cpu!=6,resources={"memory_peak_bytes":1},
                               metrics=dict(acked_s=cpu,seconds=1,cpu_per_1k=1,ack_ms={"p99":1}))
                    save(root/"pilot"/str(cpu)/(job.case+".json"),row)
            freeze(root,"test","kafka","durable")
            with self.assertRaises(ValueError):
                gate(root,config,meta,"correctness")
            selected = tuning("kafka","durable",4)
            gate(root,selected,meta,"correctness")
            with self.assertRaises(RuntimeError):
                gate(root,selected,meta,"official")
            for job in suite("correctness",selected):
                path = root/"correctness"/(job.size+".json")
                save(path,dict(meta,timestamp="unit",job=job.data(),config=selected,passed=True))
            self.assertEqual(len(load_rows(root/"correctness")),3)
            gate(root,selected,meta,"official")
            with self.assertRaises(RuntimeError):
                gate(root,selected,dict(meta,isolation="preliminary"),"official")
            with self.assertRaises(FileExistsError):
                save(path,{})
            self.assertTrue(load_rows(root/"correctness")[0]["passed"])

    def test_old_range_must_start_at_first_id(self):
        data = Dataset([(b"a",b"{}",0)]*3,3,1)
        ledger = Ledger(data)
        ledger.committed = {1:1,2:2}
        with self.assertRaises(ValueError):
            verify_prefix(ledger)
