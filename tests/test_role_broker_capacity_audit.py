from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from broker_capacity_audit import controllers
from experiment import digest


class CapacityHistory(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.exp = Path(tmp.name).resolve()
        self.jobs = [dict(name=n+s) for n in ("first","next") for s in ("_start","","_check","_stop")]
        self.queue = "p4_bulk50_n5_v3"
        self.log = self.exp/(self.queue+"-next_start-1.log")
        self.log.write_text("  File 'benchmark/roles/broker_series.py', line 94, in run\n"
                            "    assert shutil.disk_usage(exp).free > 8*1024**3\nAssertionError\n")
        self.backup = self.exp/(self.queue+"-before-121314123456.json")
        bad = dict(log=str(self.log),command=["python","benchmark/roles/broker_series.py",
                                             str(self.exp),self.queue,"next","start"],exit_code=1)
        self.final = dict(pid=2,pid_creation=3,source_sha256="c",plan_sha256="p",
                          steps={j["name"]:dict(status="passed",attempts=[dict(exit_code=0)]) for j in self.jobs})
        self.final["steps"]["next_start"]["attempts"].insert(0,bad)
        old = deepcopy(self.final)
        old.update(pid=1,phase="next_start")
        old["steps"] = {job["name"]:old["steps"][job["name"]] for job in self.jobs[:4]}
        old["steps"]["next_start"]=dict(status="failed",attempts=[bad])
        self.backup.write_text(json.dumps(old))
        self.final["prior_attempt"]=str(self.backup)

    def audit(self):
        return controllers(self.exp,self.queue,self.final,self.jobs)

    def test_live_windows_are_separate(self):
        owners, gaps = self.audit()
        self.assertEqual([row["pid"] for row in owners],[1,2])
        self.assertEqual([row["step"] for row in gaps],["next_start"])

    def test_cannot_retry_measurement(self):
        self.final["steps"]["next"]["attempts"].insert(0,dict(exit_code=1))
        with self.assertRaisesRegex(ValueError,"repeat"):
            self.audit()

    def test_changed_prior(self):
        self.final["steps"]["first"]["evidence"] = dict(path="new")
        with self.assertRaisesRegex(ValueError,"changed"):
            self.audit()

    def test_docker_failure_rejected(self):
        self.log.write_text("Docker unexpected EOF\n")
        with self.assertRaisesRegex(ValueError,"disk preflight"):
            self.audit()

    def test_no_external_backup(self):
        self.final["prior_attempt"]=str(self.exp.parent/self.backup.name)
        with self.assertRaisesRegex(ValueError,"backup"):
            self.audit()

    def test_pause_after_disk_refusal(self):
        trial = "bulk50_kafka_r5"
        for job in self.jobs[:4]:
            self.final["steps"].pop(job["name"])
        self.jobs = self.jobs[4:] + [dict(name=trial+s) for s in ("_start","","_check","_stop")]
        old = json.loads(self.backup.read_bytes())
        old["steps"] = {"next_start":old["steps"]["next_start"]}
        self.backup.write_text(json.dumps(old))
        start = self.exp/"broker_series"/self.queue/(trial+"_start.json")
        start.parent.mkdir(parents=True)
        start.write_text('{"started_at":"new"}')
        saved = start.with_suffix(".paused.json")
        saved.write_text('{"started_at":"old"}')
        log = self.exp/f"{self.queue}-{trial}-1.log"
        log.write_text("partial")
        steps = self.final["steps"]
        steps[trial+"_start"] = dict(status="passed",attempts=[dict(log="old",exit_code=0)],
                                     evidence=dict(path=str(start),sha256=digest(saved)))
        steps[trial] = dict(status="running",attempts=[dict(log=str(log))])
        backup = self.exp/(self.queue+"-before-221314123456.json")
        backup.write_text(json.dumps(dict(self.final,phase=trial)))
        pause = dict(trial=trial,start_sha256=digest(saved),log_sha256=digest(log),
                     saved_start=str(saved),backup_sha256=digest(backup))
        self.final.update(pid=3,prior_attempt=str(backup),user_pause=pause)
        for job in self.jobs[4:]:
            step = steps.setdefault(job["name"],dict(attempts=[]))
            step.update(status="passed")
            step["attempts"].append(dict(exit_code=0,log="new"))
        owners,gaps = self.audit()
        self.assertEqual([row["pid"] for row in owners],[1,2,3])
        self.assertEqual(gaps[-1]["reason"],"user_pause")
        self.assertFalse(Path(gaps[-1]["saved_start"]).is_absolute())
        log.write_text("changed")
        with self.assertRaisesRegex(ValueError,"pause receipt"):
            self.audit()
