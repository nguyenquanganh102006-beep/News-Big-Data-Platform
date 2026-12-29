import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch, MagicMock

from . import chain, report, workloads
from .test_contract import fixture


class ChainTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        results = patch.object(chain,"RESULTS",Path(tmp.name))
        results.start()
        self.addCleanup(results.stop)

    def test_exact_phase3_gate(self):
        from phase3.v2.a2.progress import plan
        with TemporaryDirectory() as directory:
            path = Path(directory)/"checks.csv"
            self.assertFalse(chain.valid_checks(path))
            rows = [(*key,"pass") for key in plan(19)]
            for data,ok in [(rows,True),(rows[:-1],False),(rows+[rows[0]],False),
                            (rows[1:]+[(*rows[0][:-1],"failed")],False)]:
                with path.open("w",newline="") as out:
                    writer = csv.writer(out)
                    writer.writerow(["engine","benchmark","scenario","repeat","status"])
                    writer.writerows(data)
                self.assertEqual(chain.valid_checks(path),ok)

    def test_no_parallel_launch(self):
        with patch.object(chain,"boundary"),patch.object(chain,"status"),patch.object(chain.time,"sleep"), \
             patch.object(chain,"running_p3",side_effect=[True,False]), \
             patch.object(chain,"valid_checks",return_value=True),patch.object(chain,"run") as run:
            chain.wait_phase3()
            run.assert_not_called()

    def test_complete_order(self):
        with patch.object(chain,"wait_resources"),patch.object(chain,"run") as run, \
             patch.object(chain,"finished",return_value=True),patch.object(chain,"status"):
            chain.gold()
        jobs = [c.args[0][3:5] for c in run.call_args_list if c.args[0][2]=="phase4.launch"]
        self.assertEqual(jobs,[["build"]]+[[mode,db] for mode in
            ("init","correctness","smoke","pilot","resume") for db in chain.launch.DBS])

    def test_pressure_retries_only_the_interrupted_stage(self):
        import subprocess
        for code in (75, 1):
            with patch.object(chain,"wait_resources"), patch.object(chain,"run") as run, \
                 patch.object(chain.time,"sleep"), patch.object(chain,"finished",return_value=True), \
                 patch.object(chain,"status"):
                run.side_effect = [None, subprocess.CalledProcessError(code,"init")] + [None]*19
                if code==1:
                    with self.assertRaises(subprocess.CalledProcessError):
                        chain.gold(reuse_images=True)
                    self.assertEqual(run.call_count,2)
                else:
                    chain.gold(reuse_images=True)
                    self.assertEqual(run.call_args_list[1],run.call_args_list[2])
                    self.assertEqual(run.call_args_list[3].args[1],"init-postgres")

    def test_official_requires_every_repetition(self):
        rows = [dict(database=db,dataset=size,workload=w,scenario=s,concurrency=n,repetition=i,
                     status="passed",correctness=True,error_count=0,mode="official",
                     isolation="OFFICIAL_ISOLATED",config_hash="test",dataset_hash=size)
                for db in chain.launch.DBS for size in "SML"
                for w,s,n in workloads.matrix("official",size)
                for i in ([1] if w=="D0" else range(4))]
        self.assertTrue(chain.finished(rows))
        duck = [r for r in rows if r["database"]=="duckdb"]
        self.assertTrue(chain.finished(duck,("duckdb",)))
        self.assertFalse(chain.finished(duck[:-1],("duckdb",)))
        self.assertFalse(chain.finished(duck,("postgres",)))
        self.assertFalse(chain.finished(rows[:-1]))
        self.assertFalse(chain.finished(rows[1:]+[rows[-1]]))
        rows[0]["correctness"] = False
        self.assertFalse(chain.finished(rows))

    def test_docker_timeout_waits_for_existing_worker(self):
        from requests.exceptions import ReadTimeout
        busy = {"phase3_verified":265,"containers":[{"project":chain.launch.PROJECT,"service":"client"}]}
        idle = dict(busy,containers=[])
        with patch.object(chain,"boundary"), patch.object(chain,"status"), patch.object(chain.time,"sleep") as sleep, \
             patch.object(chain,"running_p3",return_value=False), patch.object(chain.docker,"from_env"), \
             patch.object(chain.launch,"inspect",side_effect=[ReadTimeout(),busy,idle]), \
             patch.object(chain.launch,"blockers",return_value=[]),patch.object(chain,"release_server") as release:
            chain.wait_resources(False,"postgres")
            self.assertEqual(sleep.call_count,2)
            release.assert_not_called()

    def test_resume_skips_verified_database(self):
        folder = chain.RESULTS/"official"
        folder.mkdir()
        (folder/"duckdb_example.json").write_text(json.dumps(dict(status="passed",correctness=True,error_count=0)))
        with patch.object(chain,"wait_resources"),patch.object(chain,"run") as run, \
             patch.object(chain,"finished",return_value=True),patch.object(chain,"status"):
            chain.measure(("resume",))
            self.assertEqual([c.args[1] for c in run.call_args_list],
                             ["resume-postgres","resume-mongodb","report-resume"])

    def test_event_before_foreign_key(self):
        state = json.loads(json.dumps(fixture(),sort_keys=True))
        db = MagicMock()
        db.export.return_value = state
        workloads.load(db,state)
        self.assertTrue(db.write.call_args_list[0].args[0]["events"])

    def test_report_session(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            path = root/"gold1"/"official"/"row.json"
            path.parent.mkdir(parents=True)
            row = dict(database="duckdb",dataset="S",dataset_hash="fixture",workload="D0",scenario="test",
                       concurrency=1,repetition=1,mode="official",isolation="OFFICIAL_ISOLATED",
                       config_hash="test",resource_config="test",status="failed",error_count=1)
            path.write_text(json.dumps(row))
            self.assertEqual(next(report.read_records(root))["session"],"gold1")
            self.assertTrue((report.report(root,root/"out")/"report.md").exists())
