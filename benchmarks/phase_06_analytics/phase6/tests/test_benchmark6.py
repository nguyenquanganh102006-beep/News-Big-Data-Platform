from types import SimpleNamespace
from datetime import datetime,timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl
from phase6.benchmark import monitor,resume,scoring,workloads
from phase6.benchmark.queries import comparison
from phase6.benchmark.launch import guard,preflight
from phase6.v2.calendar import compare


class Benchmark(unittest.TestCase):
    def test_docker_page_drift_only(self):
        hw=dict(host_cpu=16,docker_ram=8172462080)
        self.assertTrue(resume.same_hardware(hw,dict(hw,docker_ram=8172466176)))
        self.assertFalse(resume.same_hardware(hw,dict(hw,docker_ram=8172466177)))
        self.assertFalse(resume.same_hardware(hw,dict(hw,host_cpu=12)))

    def test_preserve_prior_official_measurements(self):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            original=dict(hardware={"cpu":8},approval="matrix",config={"AN0":"before"})
            changed=dict(original,config={"AN0":"after"})
            key="official-AN0-00-1"
            row={"run_key":key,"status":"PASS"}
            resume.atomic(folder/"official-lock.json",original)
            self.assertEqual(resume.official_path(folder).name,"official-lock.json")
            resume.atomic(folder/key/"passed.json",row)
            resume.atomic(folder/"official-no-reserve.json",changed)
            saved={key:resume.fingerprint(row)}
            resume.atomic(folder/"host-policy.json",dict(before=resume.fingerprint(original),
                after=resume.fingerprint(changed),checkpoints=saved))
            self.assertEqual(resume.official_path(folder).name,"official-no-reserve.json")
            self.assertEqual(resume.official_history(folder,original),(changed,saved))
            with self.assertRaises(ValueError):
                resume.official_history(folder,dict(original,approval="different"))
            resume.atomic(folder/key/"passed.json",dict(row,status="FAIL"))
            with self.assertRaises(ValueError):
                resume.official_history(folder,original)

    def test_scope_change_is_narrow(self):
        from phase6.benchmark import pilot
        from phase6.benchmark.launch import approval
        old=dict(approval=pilot.BEFORE_TRINO_REMOVAL,config=dict.fromkeys(["AN0","AN1","AN2","AN3","AN4"]))
        self.assertTrue(pilot.reduced_scope(old,approval()))
        self.assertFalse(pilot.reduced_scope(dict(approval=approval()),approval()))
        with self.assertRaises(ValueError):
            pilot.reduced_scope(old,"changed")
        with self.assertRaises(ValueError):
            pilot.reduced_scope(dict(old,config={"AN0":None}),approval())

    def test_locked_matrix(self):
        rows=[r for r in workloads.matrix() if r["stage"]=="official"]
        self.assertEqual(len(rows),40)
        self.assertEqual({r["users"] for r in rows},{1,4,8})
        self.assertTrue(all(r["warmups"]==int(r["scenario"] not in ("cold","sync","refresh")) and r["repetitions"]==3 for r in rows))
        for r in rows:
            self.assertEqual(len(workloads.sequence(r)),r["requests"])
        ids=workloads.sequence(next(workloads.cells("correctness","AN1")))
        self.assertEqual((len(ids),ids[-1]),(31,"AQ8"))

    def test_no_parallel_phase5(self):
        with TemporaryDirectory() as tmp:
            path=Path(tmp)/"marker"
            path.write_text("phase5\n\nmeasure\n")
            with self.assertRaises(SystemExit):
                guard("official",path)
        with self.assertRaises(ValueError):
            preflight({"services":dict.fromkeys(("mongo","client"),
                dict(cpus=5,mem_limit=4*2**30,memswap_limit=4*2**30))},["mongo"])

    def test_history(self):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            resume.lock(folder,dict(version=2))
            with self.assertRaises(ValueError):
                resume.lock(folder,dict(version=3))
            resume.finish(folder,"a",dict(run_id="1",status="FAIL",run_key="a"))
            self.assertFalse(resume.done(folder,"a"))
            row=dict(run_id="2",status="PASS",run_key="a")
            resume.finish(folder,"a",row)
            self.assertTrue(resume.done(folder,"a"))
            with self.assertRaises(ValueError):
                resume.finish(folder,"a",row)
            self.assertTrue((folder/"a/1.json").exists())
            with self.assertRaises(ValueError):
                resume.session("../x")

    def test_statistics(self):
        rows=[dict(ok=True,ms=x) for x in range(1,101)]+[dict(ok=False,error="TimeoutError")]
        result=monitor.summary(rows,2)
        self.assertEqual((result["timeouts"],result["p95_ms"],result["success_qps"]),(1,95,50))
        self.assertIsNone(result["p99_ms"])
        self.assertEqual(monitor.summary(rows*10,20)["p99_ms"],99)

    def test_scores(self):
        self.assertEqual(scoring.normalized([1,2],"lower"),[1,0])
        with self.assertRaises(ValueError):
            scoring.sensitivity({})
        data={f"AN{i}":dict(correct=i!=0,axes={axis:{"one":{k:i for k in metrics}}
              for axis,metrics in scoring.CONFIG["metrics"].items()}) for i in range(4)}
        scores=scoring.sensitivity(data,True)
        self.assertNotIn("AN0",scores["proposed"])
        self.assertEqual(len(scores),4)

    def test_civil_period_projection(self):
        stamp=datetime(2024,2,29,18,tzinfo=timezone.utc)
        events=pl.DataFrame(dict(event_id=["a","b","c"],
            first_published_at=[datetime(2024,2,29,17,20,tzinfo=timezone.utc),stamp,None],
            total_fatalities=[0,3,None],total_injuries=[None,1,2]))
        self.assertEqual(list(comparison(events,stamp)),compare(events,stamp))

    def test_incremental_source(self):
        from phase6.tests.test_sync6 import check_source
        check_source(self)

    def test_stack(self):
        result=monitor.stack_summary([dict(t=i,services={
            n:dict(cpu_s=i,rss=2,read=i,write=i) for n in ("mongo","client")})
            for i in range(2)])
        self.assertEqual(result["stack_peak_bytes"],4)
        self.assertEqual(result["services"]["mongo"]["cpu_seconds"],1)
