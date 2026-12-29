"""Tiny deterministic fixtures only. Never run a service or produce benchmark data."""
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from phase6.benchmark import launch, monitor, ranking, resume, scoring, workloads


def point(t, a, b):
    return dict(t=t,services={n:dict(cpu_s=t,rss=rss,rx=t,tx=t*2,write=t*3)
                for n,rss in (("mongo",a),("client",b)) if rss is not None})


class ResourceTests(TestCase):
    def test_coincident_peak_incomplete_and_delta(self):
        values=monitor.stack_summary([point(0,8,1),point(1,None,50),point(2,2,9)])
        self.assertEqual(values["stack_peak_bytes"],11)
        self.assertEqual(values["stack_avg_bytes"],10)
        self.assertEqual(values["missing_samples"],1)
        self.assertEqual(values["cpu_seconds"],4)
        self.assertEqual(values["average_cores"],2)
        self.assertEqual(values["write_bytes"],12)
        self.assertEqual(values["tx_bytes"],8)
        self.assertIsNone(values["read_bytes"])
        self.assertIsNone(monitor.stack_summary([point(1,1,1)])["cpu_seconds"])

    @patch.object(launch,"sleep")
    @patch.object(launch,"pressure",return_value={"mongo":{"oom":0},"client":{"oom":0}})
    @patch.object(launch,"stats")
    def test_short_cell(self,stats,pressure,sleep):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            resume.atomic(folder/"older.start",{"run_id":"older"})
            stats.side_effect=[point(i,2,3)["services"] for i in (0,5,6,9)]
            meter=launch.HostMeter(folder,["mongo"],2,None)
            meter.sample()
            for edge in ("start","stop"):
                resume.atomic(folder/("run."+edge),{"run_id":"run"})
                meter.poll()
                self.assertTrue((folder/("run."+edge+".ack")).exists())
            self.assertEqual(meter.windows["measured"]["cpu_seconds"],2)
            self.assertEqual(meter.windows["preparation"]["cpu_seconds"],10)
            self.assertEqual(meter.windows["background"]["cpu_seconds"],6)

    @patch.object(launch,"stats",return_value={})
    def test_no_partial_ack(self,stats):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            meter=launch.HostMeter(folder,["mongo"],2,None)
            resume.atomic(folder/"run.start",{"run_id":"run"})
            with self.assertRaises(RuntimeError):
                meter.poll()
            self.assertFalse((folder/"run.start.ack").exists())

    def test_scope_quota(self):
        import yaml
        cfg=yaml.safe_load(Path("phase6/config/engines.yaml").read_text(encoding="utf8"))
        for name,spec in cfg["engines"].items():
            for scope in ("isolated","e2e"):
                command=launch.compose(name,scope)
                services={}
                for i,item in enumerate(command):
                    if item=="-f":
                        path=Path(command[i+1])
                        for service,options in yaml.safe_load(path.read_text())["services"].items():
                            services.setdefault(service,{}).update(options)
                self.assertEqual(set(spec[scope]),set(launch.services(name,scope))|{"client"})
                for service in spec[scope]:
                    expected=cfg["services"][service]|spec.get("override",{}).get(service,{})
                    if scope=="isolated":
                        expected.update(spec.get("isolated_override",{}).get(service,{}))
                    values=services[service]
                    self.assertEqual(values["cpus"],expected["cpu"])
                    for key in ("mem_limit","memswap_limit"):
                        self.assertEqual(values[key],str(expected["ram_mib"])+"m")
                        values[key]=expected["ram_mib"]*2**20
                self.assertEqual(launch.preflight({"services":services},launch.services(name,scope)),
                                 (8,5120*2**20))


class RankingTests(TestCase):
    def test_finite(self):
        for value in (None, True, -2, float("nan"), float("inf"),"1"):
            with self.assertRaises(ValueError):
                ranking.number(value)
        self.assertEqual(scoring.normalized([1,1],"higher"),[1,1])

    def test_query_class_kept_separate(self):
        row=dict(scenario="mixed",size="S",users=4,scope="e2e",metrics={"seconds":10},
                 samples=[dict(qid="Q1",ms=1,ok=True)]*20+[dict(qid="Q2",ms=99,ok=True)])
        failures=defaultdict(list,Q2=["TimeoutError","ValueError"])
        a,b=list(ranking.measure(row,failures))
        self.assertNotEqual(a[1],b[1])
        self.assertEqual(a[2]["multi_p95_ms"],1)
        self.assertEqual(b[2]["multi_p95_ms"],99)
        self.assertAlmostEqual(b[2]["timeout_rate"],1/3)
        self.assertAlmostEqual(b[2]["error_rate"],1/3)

    def test_profiles_and_missing_metric(self):
        data={}
        for i,key in enumerate(workloads.CONFIG["engines"]):
            data[key]=dict(correct=i!=0,axes={axis:{"group":{m:i if direction=="lower" else 8-i
                           for m,direction in metrics.items()}} for axis,metrics in scoring.CONFIG["metrics"].items()})
        scores=scoring.sensitivity(data,True)
        with self.assertRaises(ValueError):
            scoring.sensitivity({**data,"AN99":data["AN1"]},True)
        self.assertEqual(len(scores),4)
        for values in scores.values():
            self.assertNotIn("AN0",values)
            self.assertEqual(max(values,key=values.get),"AN1")
        del data["AN3"]["axes"]["resources"]["group"]["sync_cpu_s_per_update"]
        with self.assertRaises(ValueError):
            scoring.sensitivity(data,True)

    def test_gate(self):
        with TemporaryDirectory() as tmp:
            folder=Path(tmp)
            resume.atomic(folder/"lock.json",dict(approval="old"))
            with patch.object(launch,"approval",return_value="new"),self.assertRaises(ValueError):
                ranking.rank(folder)
            self.assertFalse((folder/"summary/ranking_v3.json").exists())
