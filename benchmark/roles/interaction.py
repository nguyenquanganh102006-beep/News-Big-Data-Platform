"""P7 crossed broker, poll limit and Silver processor, isolated from A2 services."""
import argparse
from contextlib import ExitStack
import itertools
import json
from pathlib import Path
import random
import shutil
import subprocess
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/"src"))
from a2.config import atomic_json
from experiment import current, digest, core_fingerprint

DATASET = "W1-1000-s20261201-representative-v1"
QUEUE = "p7_live_cross_v1"
SEED = 20261223


def schedule():
    cells = list(itertools.product(("polars", "spark"), ("kafka", "redis512"), (16, 512)))
    random.Random(SEED).shuffle(cells)
    for rep in range(1, 6):
        for processor, broker, size in cells:
            yield f"cross_{processor}_{broker}_{size}_r{rep}", processor, broker, size, rep
        cells = cells[3:] + cells[:3]


def plan():
    from broker_series import FILES
    jobs = []
    for name, engine, broker, limit, rep in schedule():
        def control(action):
            return dict(name=name+"_"+action, kind="host",
                        args=["benchmark/roles/interaction.py","@host_experiment",name,action],
                        output=dict(fixed=f"{QUEUE}/{name}_{action}.json",
                                    expected=dict(status="passed",trial=name,action=action)))
        jobs.append(control("start"))
        jobs.append(dict(name=name, kind="worker",
                         args=["benchmark/roles/interaction.py","@container_experiment",name,"measure"],
                         output=dict(directory="runs",file="result.json",
                                     expected=dict(profile="P7-live",processor=engine,candidate=broker,
                                                   repetition=rep,batch_limit=limit,workload=DATASET,rate=5,
                                                   broker_committed=1000,input_rows=1000,cell=name))))
        jobs.append(dict(name=name+"_check", kind="worker",hydrate="@parent:"+name,
                         args=["benchmark/roles/validate_worker.py","@trial:"+name],
                         output=dict(parent_step=name,file="worker_validation.json",expected=dict(passed=True))))
        jobs.append(control("stop"))
    base = Path(__file__).parent
    files = [base/f for f in FILES] + [Path(__file__)] + sorted((base/"processors").glob("*.py"))
    return dict(id=QUEUE, seed=SEED, requires_queue="p6_cuda_report_v2_r5.json", jobs=jobs,
                hashes={f.relative_to(base).as_posix():digest(f) for f in files},
                scope="W1 cold, 5/s. One 2 CPU 5 GiB worker, one 1 CPU 1 GiB broker. Poll cap only.")


def bounded_poll(poll, limit):
    def call(timeout_ms=1000, max_records=512):
        return poll(timeout_ms=timeout_ms, max_records=min(limit, max_records))
    return call


def measure(exp, name, engine, broker, limit, rep):
    from processors.registry import create
    import broker_runtime_trial as trial
    from a2 import runtime
    # This fresh worker uses the P4 driver for both transports. Only the consumer
    # request size changes. The Redis transport still supports up to 512 records.
    class Runtime(runtime.Runtime):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.consumer.poll = bounded_poll(self.consumer.poll, limit)

    with ExitStack() as stack:
        adapter, scope = create(engine)
        if adapter is not None:
            stack.callback(adapter.close)
            stack.enter_context(patch.object(runtime, "prepare", adapter.prepare))
        stack.enter_context(patch.object(runtime, "Runtime", Runtime))

        def write(path, value):
            if path.name in ("result.json","config.json"):
                value.update(cell=name, processor=engine, processor_scope=scope, profile="P7-live",
                             purpose="interaction", batch_limit=limit,
                             processor_startup_seconds=adapter.startup_seconds if adapter else 0)
                if path.name=="result.json" and value["status"]=="passed":
                    value["processor_calls"] = adapter.calls if adapter else []
                    if adapter and not adapter.calls:
                        raise ValueError("Spark adapter did not run")
                    timing = json.loads((path.parent/"journal_timing.json").read_bytes())
                    stops = [0]+[r[0] for r in timing["batches"]]
                    sizes = [b-a for a,b in zip(stops,stops[1:])]
                    if stops[-1]!=1000 or min(sizes)<1 or max(sizes)>limit:
                        raise ValueError("Unexpected committed batch sizes")
                    value.update(max_batch=max(sizes), batches_at_cap=sizes.count(limit),
                                 visibility_sha256=digest(path.parent/"message_visibility.json"))
            atomic_json(path,value)
        stack.enter_context(patch.object(trial,"atomic_json",write))
        trial.run(argparse.Namespace(experiment=str(exp), series=True, dataset=DATASET, mode="live",
                                     backend=broker, rate=5, repetition=rep))


def lifecycle(exp, name, broker, action):
    from broker_series import COMPOSE, SERVERS, details, image_id, BASE, EXPECTED_BASE
    from checked_trial import load_checked
    service = "p4-log" if broker=="kafka" else "p4-list"
    state = json.loads((exp/(QUEUE+".json")).read_bytes())
    if (digest(exp/(QUEUE+"_plan.json")) != state["plan_sha256"] or core_fingerprint()!=state["source_sha256"]
            or image_id(BASE)!=EXPECTED_BASE or state["phase"]!=name+"_"+action):
        raise ValueError("Unexpected plan, worker or owner")
    output = exp/QUEUE/(name+"_"+action+".json")
    if output.exists():
        raise FileExistsError(output)
    if action=="start":
        if json.loads((exp/(QUEUE+"_plan.json")).read_bytes())!=plan():
            raise ValueError("Changed P7 configuration")
        active = subprocess.check_output(["docker","ps","--filter","label=com.docker.compose.project=news-role-benchmark",
                                          "--format","{{.Names}}"],text=True)
        if active.strip() or shutil.disk_usage(exp).free < 8*1024**3:
            raise RuntimeError("Benchmark services busy or insufficient disk space")
        subprocess.run(COMPOSE+["up","-d","--wait","--wait-timeout","180",service],check=True)
    server = details("news-role-benchmark-"+service+"-1")
    labels = server["Config"]["Labels"]
    if (labels["com.docker.compose.project"]!="news-role-benchmark" or labels["com.docker.compose.service"]!=service
            or server["Config"]["Image"]!=SERVERS[service] or server["HostConfig"].get("PortBindings")
            or server["State"]["Health"]["Status"]!="healthy" or server["HostConfig"]["NanoCpus"]!=10**9
            or server["HostConfig"]["Memory"]!=1024**3):
        raise ValueError("Unexpected broker")
    identity = dict(container=server["Id"], image=server["Image"], started=server["State"]["StartedAt"])
    if action=="stop":
        proof=state["steps"][name+"_start"]["evidence"]
        prior=Path(proof["path"])
        if digest(prior)!=proof["sha256"] or json.loads(prior.read_bytes())["identity"]!=identity:
            raise ValueError("Broker changed during trial")
        subprocess.run(["docker","stop","--timeout","20",server["Id"]],check=True)
        root = Path(state["steps"][name+"_check"]["evidence"]["path"]).parent
        if load_checked(root,state["source_sha256"])["cell"]!=name:
            raise ValueError("Wrong trial")
    atomic_json(output, dict(identity=identity,status="passed",trial=name,action=action))


if __name__=="__main__":
    exp = current(sys.argv[1]).resolve()
    cell, action = sys.argv[2:]
    _, processor, backend, cap, repeat = next(row for row in schedule() if row[0]==cell)
    if action=="measure":
        measure(exp,cell,processor,backend,cap,repeat)
    elif action in ("start","stop"):
        lifecycle(exp,cell,backend,action)
    else:
        raise ValueError(action)
