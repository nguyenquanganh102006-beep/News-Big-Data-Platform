from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from redis_recovery import CUTS
from redis_recovery_lifecycle import check,owned


class RedisRecoveryTests(unittest.TestCase):
    def test_all_boundaries_and_promotion(self):
        last = None
        for stage,run_id in zip(CUTS,("p","p2","r","r")):
            crash = stage in ("staged","restart")
            row = dict(stage=stage,topic="test",raw_sha256="input",server_run_id=run_id,
                       before=last["after"] if last else [0]*4,after=list(CUTS[stage]),
                       mirror=list(CUTS[stage]),fsync=[1,int(crash)],wire_sha256="same",
                       replayed=512,inserted=487,journal={"facts_sha256":"same"})
            code = 75 if crash else 0
            check(stage,row,code,last,"test","input")
            for bad in (dict(after=[1,0,0,0]),dict(fsync=[0,0]),dict(before=[0,0,0,99])):
                with self.assertRaises(ValueError):
                    check(stage,{**row,**bad},code,last,"test","input")
            if crash:
                with self.assertRaises(ValueError):
                    check(stage,row,0,last,"test","input")
                with self.assertRaises(ValueError):
                    check(stage,dict(row,mirror=[0]*4),code,last,"test","input")
            if stage=="restart":
                with self.assertRaises(ValueError):
                    check(stage,dict(row,server_run_id="p"),code,last,"test","input")
            last = row

    def test_container_scope(self):
        labels = {"com.docker.compose.project":"private","com.docker.compose.service":"primary"}
        info = dict(Config=dict(Labels=labels),HostConfig={},State=dict(Running=True),Image="i",Id="id",
                    NetworkSettings=dict(Networks={"private_default":{}}))
        self.assertEqual(owned(info,"private","primary","i"),"id")
        for project,service in (("other","primary"),("private","replica")):
            with self.assertRaises(ValueError):
                owned(info,project,service,"i")
        info["HostConfig"]["PortBindings"]={"6379/tcp":[]}
        with self.assertRaises(ValueError):
            owned(info,"private","primary","i")
