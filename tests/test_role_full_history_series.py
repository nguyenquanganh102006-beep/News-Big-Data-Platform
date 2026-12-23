from copy import deepcopy
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
import full_history_series as w
from full_history_report import summarize, timing


class FullHistoryTests(unittest.TestCase):
    def setUp(self):
        self.spec = w.plan("p1_full_history_v1","previous",
            dict(trial_count=150,ranking_eligible=False,core_sha256="core",protocol_sha256="protocol"),
            dict(id=w.DATASET,rows=238106,valid_input_rows=237868,expected_invalid_rows=238,
                 ready=True,raw_sha256="raw"),"broker")
        self.info = dict(Name="/"+w.SERVER, Image="broker",Id="private",
            State=dict(Status="exited",Running=False),
            Config=dict(Image=w.SERVICE_IMAGE,Labels={"com.docker.compose.project":"news-role-benchmark",
                                                      "com.docker.compose.service":"kafka"}),
            HostConfig=dict(NanoCpus=10**9,Memory=768*1024**2,
                            PortBindings={"39092/tcp":[{"HostIp":"127.0.0.1","HostPort":"39092"}]}))

    def test_replay_and_validation_order(self):
        jobs = self.spec["jobs"]
        self.assertEqual(len(jobs),20)
        for i,(key,engine,rep) in enumerate(w.schedule()):
            output = jobs[i*2]["output"]["expected"]
            self.assertEqual((output["candidate"],output["repetition"]),(engine,rep))
            self.assertEqual(output["kafka_committed"],238106)
            self.assertEqual(output["expected_quarantine"],238)
            self.assertTrue(output["replay_unchanged"])
            self.assertEqual(jobs[i*2+1]["hydrate"],"@parent:"+key)

    def test_summary_pairs_by_repetition(self):
        rows = [dict(rep=rep,candidate=engine,timing={"wall_s":rep+2*(engine=="spark")})
                for _,engine,rep in reversed(list(w.schedule()))]
        self.assertEqual(summarize(rows)["wall_s"]["spark_minus_polars"]["bootstrap_95"],[2,2])
        rows[0]["rep"]=1
        with self.assertRaises(ValueError):
            summarize(rows)

    def test_timing_includes_startup(self):
        sample = dict(end_to_end_including_engine_setup_s=110,duration_s=100,enqueue_seconds=20,
                      drain_and_publish_seconds=80,input_rows=238106,container_cpu_seconds_including_setup=120,
                      runtime=dict(cgroup_limits={"cpu.max":"200000 100000","memory.max":"5368709120"}))
        stats=timing(sample,[dict(cgroup_memory_peak=100)])
        self.assertEqual(stats["setup_s"],10)
        self.assertEqual(stats["rows_per_s"],238106/110)
        with self.assertRaises(ValueError):
            timing(dict(sample,drain_and_publish_seconds=90),[dict(cgroup_memory_peak=100)])

    def test_foreign_service_and_wrong_limits(self):
        w.check_server(self.info,"broker")
        for key,value in (("NanoCpus",2*10**9),("Memory",512),("PortBindings",{})):
            clone = deepcopy(self.info)
            clone["HostConfig"][key] = value
            with self.assertRaises(ValueError):
                w.check_server(clone,"broker")
        self.info["Config"]["Labels"]["com.docker.compose.project"]="news-platform"
        with self.assertRaises(ValueError):
            w.check_server(self.info,"broker")

    def test_space_gate_before_start(self):
        with (patch.object(w,"core_fingerprint",return_value="core"),
              patch.object(w,"image_id",side_effect=[w.EXPECTED_BASE,"broker"]),
              patch.object(w,"digest",side_effect=["protocol",*self.spec["hashes"].values()]),
              patch.object(w.shutil,"disk_usage",return_value=SimpleNamespace(free=w.RESERVE-1)),
              patch.object(w.subprocess,"run") as command):
            with self.assertRaises(OSError):
                w.preflight(Path("trial"),self.spec)
            command.assert_not_called()

    def test_worker_failure_stops_only_owned_broker(self):
        with TemporaryDirectory() as tmp:
            exp=Path(tmp)
            q=self.spec["id"]
            step=self.spec["jobs"][0]["name"]
            path=exp/(q+"_plan.json")
            path.write_text(json.dumps(self.spec))
            (exp/(q+".json")).write_text(json.dumps(dict(phase=step,plan_sha256=w.digest(path))))
            live=dict(self.info,State=dict(Status="running",Running=True,Health=dict(Status="healthy"),StartedAt="t"))
            with (patch.object(w,"preflight",return_value=("private",w.RESERVE)),
                  patch.object(w,"details",side_effect=[live,live,self.info]),
                  patch.object(w.subprocess,"run",side_effect=[None,RuntimeError("worker failed"),None]) as cmd):
                with self.assertRaisesRegex(RuntimeError,"worker failed"):
                    w.run(exp,q,step)
                self.assertEqual(cmd.call_args_list[-1].args[0],["docker","stop","--timeout","20","private"])
