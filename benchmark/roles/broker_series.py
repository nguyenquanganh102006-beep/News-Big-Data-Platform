"""Construct balanced P4 cohorts, run one capped broker at a time, retain every trial."""
import json
from pathlib import Path
import random
import re
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current, core_fingerprint, digest
from sql_query_lifecycle import details, image_id, BASE, EXPECTED_BASE

COMPOSE = ["docker", "compose", "-f", "benchmark/roles/compose_broker_series.yaml"]
SERVERS = {"p4-list": "redis:7.4.2", "p4-log": "apache/kafka:3.9.1"}
WORKLOADS = {
    "regular": ("live", "W1-1000-s20261201-representative-v1", 1000, 5),
    "pressure": ("live", "W1-10000-s20261201-frozen-v1", 10000, 50),
    "bulk10": ("bulk", "W2-10000-s20261201-frozen-v1", 10000, None),
    "bulk50": ("bulk", "W2-50000-s20261201-frozen-v1", 50000, None),
}
SEED = 20261219
FILES = ("broker_runtime_trial.py", "broker_timing.py", "broker_series.py", "broker_archive.py", "redis_watermark.py",
         "redis_list_broker.py", "compose_broker_series.yaml", "compose.yaml")


def schedule():
    rng = random.Random(SEED)
    order = ["kafka", "redis512", "redis1"]
    rng.shuffle(order)
    result = []
    for i in range(5):
        if i == 3:
            order.reverse()
        result.extend((i+1, backend) for backend in order)
        order = order[1:] + order[:1]
    return result


def plan(workload, dependency, version=1):
    mode, dataset, rows, rate = WORKLOADS[workload]
    queue = f"p4_{workload}_n5_v{version}"
    jobs = []
    for repetition, backend in schedule():
        name = f"{workload}_{backend}_r{repetition}"
        def control(action):
            jobs.append(dict(name=name+"_"+action, kind="host",
                             args=["benchmark/roles/broker_series.py", "@host_experiment", queue, name, action],
                             output=dict(fixed=f"broker_series/{queue}/{name}_{action}.json",
                                         expected=dict(action=action, trial=name, status="passed"))))
        control("start")
        args = ["benchmark/roles/broker_runtime_trial.py", "--series", "--experiment", "@container_experiment",
                "--dataset", dataset, "--backend", backend, "--mode", mode, "--repetition", str(repetition)]
        if rate:
            args.extend(["--rate", str(rate)])
        expected = dict(candidate=backend, workload=dataset, profile="P4-"+mode, input_rows=rows,
                        broker_committed=rows, repetition=repetition, rate=rate, purpose="broker", series=True)
        if mode == "bulk":
            expected["replay_unchanged"] = True
        jobs.append(dict(name=name, kind="worker", args=args,
                         output=dict(directory="runs", file="result.json", expected=expected)))
        jobs.append(dict(name=name+"_check", kind="worker", hydrate="@parent:"+name,
                         args=["benchmark/roles/validate_worker.py", "@trial:"+name],
                         output=dict(parent_step=name, file="worker_validation.json", expected={"passed": True})))
        control("stop")
    return dict(id=queue, requires_queue=dependency+".json", jobs=jobs, seed=SEED,
                hashes={file: digest(Path(__file__).parent / file) for file in FILES},
                scope="Polars cold model. One broker 1 CPU 1 GiB, worker 2 CPU 5 GiB. Private Docker volumes.")


def run(exp, queue, name, action):
    match = re.fullmatch(r"p4_(regular|pressure|bulk10|bulk50)_n5_v[0-9]+", queue)
    assert match and action in ("start", "stop")
    profile = match.group(1)
    names = {f"{profile}_{b}_r{r}": b for r, b in schedule()}
    backend = names[name]
    service = "p4-log" if backend == "kafka" else "p4-list"
    state = json.loads((exp / (queue + ".json")).read_bytes())
    plan_file = exp / (queue + "_plan.json")
    assert digest(plan_file) == state["plan_sha256"]
    hashes = json.loads(plan_file.read_bytes())["hashes"]
    assert core_fingerprint() == state["source_sha256"] and image_id(BASE) == EXPECTED_BASE
    folder = exp / "broker_series" / queue
    output = folder / f"{name}_{action}.json"
    assert not output.exists()
    report = dict(status="passed", action=action, trial=name, core_sha256=state["source_sha256"], service=service)
    if action == "start":
        assert all(digest(Path(__file__).parent / f) == hashes[f] for f in FILES)
        assert shutil.disk_usage(exp).free > 8*1024**3
        active = subprocess.check_output(["docker", "ps", "--filter", "label=com.docker.compose.project=news-role-benchmark",
                                          "--format", "{{.Names}}"], text=True).strip()
        if active:
            raise RuntimeError("Another benchmark service is active: " + active)
        started = time.perf_counter()
        subprocess.run(COMPOSE + ["up", "-d", "--wait", "--wait-timeout", "180", service], check=True)
        report["startup_s"] = time.perf_counter() - started
    server = details("news-role-benchmark-" + service + "-1")
    labels = server["Config"]["Labels"]
    assert labels["com.docker.compose.project"] == "news-role-benchmark"
    assert labels["com.docker.compose.service"] == service and server["Config"]["Image"] == SERVERS[service]
    assert server["State"]["Health"]["Status"] == "healthy" and not server["HostConfig"].get("PortBindings")
    assert server["HostConfig"]["NanoCpus"] == 10**9 and server["HostConfig"]["Memory"] == 1024**3
    report.update(container=server["Id"], image_id=server["Image"], started_at=server["State"]["StartedAt"])
    if action == "stop":
        proof = state["steps"][name+"_start"]["evidence"]
        path = Path(proof["path"])
        assert path.parent == folder and digest(path) == proof["sha256"]
        before = json.loads(path.read_bytes())
        assert all(before[k] == report[k] for k in ("container", "image_id", "started_at", "service"))
        subprocess.run(["docker", "stop", "--timeout", "20", server["Id"]], check=True)
        checked = Path(state["steps"][name+"_check"]["evidence"]["path"]).parent
        value = load_checked(checked, state["source_sha256"])
        assert value["candidate"] == backend and value["series"]
        assert all(value["harness_sha256"][f] == hashes[f] for f in FILES)
        report["trial_id"] = checked.name
    atomic_json(output, report)


if __name__ == "__main__":
    run(current(sys.argv[1]).resolve(), *sys.argv[2:])
