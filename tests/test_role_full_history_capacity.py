from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from full_history_capacity import refusal, completed_attempts
import json


class CapacityAudit(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.queue = "p1_full_history_v1"
        self.step = "w3_spark_r1"
        self.log = self.root/f"{self.queue}-{self.step}-1.log"
        self.log.write_text('  File "benchmark/roles/full_history_series.py", line 71, in preflight\n'
                            '    raise OSError(f"Insufficient W3 disk space: {free} bytes free")\n'
                            'OSError: Insufficient W3 disk space: 100 bytes free\n')
        cmd = ["python","benchmark/roles/full_history_series.py",str(self.root),self.queue,self.step]
        self.job = dict(status="failed", attempts=[dict(command=cmd,exit_code=1,log=str(self.log),before=[])])

    def check(self):
        return refusal(self.root,self.queue,self.step,self.job,200)

    def test_verified_refusal(self):
        self.assertEqual(self.check()[0]["free_bytes"],100)

    def test_one_measurement_after_preflight(self):
        self.job["status"]="passed"
        self.job["attempts"].append(dict(exit_code=0,before=[]))
        receipt=self.root/f"{self.queue}_{self.step}_0123456789.json"
        receipt.write_text(json.dumps(dict(step=self.step,phase="measured",stopped=True,free_before=220)))
        result=completed_attempts(self.root,self.queue,self.step,self.job,200)
        self.assertEqual(result["measurement_attempts"],1)
        self.assertEqual(len(result["preflight_refusals"]),1)
        receipt.with_name(f"{self.queue}_{self.step}_1111111111.json").touch()
        with self.assertRaisesRegex(ValueError,"one successful"):
            completed_attempts(self.root,self.queue,self.step,self.job,200)

    def test_different_failure(self):
        self.log.write_text("RuntimeError: Kafka failed to start")
        with self.assertRaisesRegex(ValueError,"disk refusal"):
            self.check()

    def test_recovered_worker_requires_matching_docker_evidence(self):
        from experiment import digest
        from full_history_series import EXPECTED_BASE, DATASET
        worker = "news-role-benchmark-worker-q-"+self.step+"-1234abcd"
        result_path = self.root/"runs"/"trial"/"result.json"
        result_path.parent.mkdir(parents=True)
        result = dict(trial_id="trial",status="passed",runtime=dict(container_hostname="a"*12),
                      candidate="spark",repetition=1)
        result_path.write_text(json.dumps(result))
        receipt = self.root/f"{self.queue}_{self.step}_0123456789.json"
        receipt.write_text(json.dumps(dict(step=self.step,phase="measuring",free_before=250,worker_image=EXPECTED_BASE)))
        self.log.write_text(" Container "+worker+" Created")
        self.job["attempts"][0].pop("exit_code")
        self.job.update(status="passed",adopted_retained_output=True,
                        evidence=dict(path=str(result_path),sha256=digest(result_path)))
        proof = self.root/("recovery_"+worker+".json")
        log = proof.with_suffix(".log")
        log.write_text(json.dumps(result))
        cmd = ["python","benchmark/roles/bulk_trial.py","--experiment",
               "/project/data_artifacts/architecture_benchmark/"+self.root.name,"--dataset",DATASET,
               "--processor","spark","--repetition","1","--cache-profile","cold"]
        record = dict(name=worker,command=cmd,image=EXPECTED_BASE,receipt=json.loads(receipt.read_bytes()),
                      receipt_sha256=digest(receipt),exit_code=0,log_exit=0,stopped=True,
                      log_sha256=digest(log),observed=1,finished=2,id="a"*64)
        def verify():
            return completed_attempts(self.root,self.queue,self.step,self.job,200)
        with self.assertRaises(ValueError):
            verify()
        proof.write_text(json.dumps(record))
        self.assertTrue(verify()["host_observation_interrupted"])
        for field,bad in (("id","b"*64),("exit_code",1),("stopped",False),("log_sha256","0"*64)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                proof.write_text(json.dumps({**record,field:bad}))
                verify()

    def test_broker_started(self):
        (self.root/f"{self.queue}_{self.step}_0123456789.json").touch()
        with self.assertRaisesRegex(ValueError,"broker startup"):
            self.check()

    def test_unaccounted_trial(self):
        folder = self.root/"runs"/"another"
        folder.mkdir(parents=True)
        (folder/"result.json").touch()
        with self.assertRaisesRegex(ValueError,"changed outputs"):
            self.check()
