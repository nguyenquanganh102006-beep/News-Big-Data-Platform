"""Validate W3 repetitions against frozen inputs, A2 functional baseline and paired timings."""
import json
import math
from pathlib import Path
from statistics import median
import sys

from broker_report import paired
from checked_trial import load_checked
from experiment import current, digest
from full_history_series import DATASET, RESERVE, schedule
from full_history_capacity import completed_attempts


def timing(r, resources):
    setup = r["end_to_end_including_engine_setup_s"]
    if not (setup >= r["duration_s"] > r["enqueue_seconds"] > 0 and
            math.isclose(r["duration_s"], r["enqueue_seconds"]+r["drain_and_publish_seconds"])):
        raise ValueError("Inconsistent backfill timing")
    if r["runtime"]["cgroup_limits"]!={"cpu.max":"200000 100000","memory.max":"5368709120"}:
        raise ValueError("Unexpected W3 worker budget")
    peak = max(row["cgroup_memory_peak"] for row in resources)
    return dict(wall_s=setup,setup_s=setup-r["duration_s"],enqueue_s=r["enqueue_seconds"],
                process_publish_s=r["drain_and_publish_seconds"],rows_per_s=r["input_rows"]/setup,
                cpu_s=r["container_cpu_seconds_including_setup"],sampled_cgroup_peak_bytes=peak)


def summarize(rows):
    groups = {}
    for candidate in ("polars","spark"):
        items = sorted((r for r in rows if r["candidate"]==candidate),key=lambda r:r["rep"])
        if [r["rep"] for r in items]!=list(range(1,6)):
            raise ValueError("Expected 5 distinct trials per candidate")
        groups[candidate] = [r["timing"] for r in items]
    stats = {}
    for metric in groups["polars"][0]:
        values = {c:[t[metric] for t in series] for c,series in groups.items()}
        if not all(math.isfinite(v) and v>=0 for group in values.values() for v in group):
            raise ValueError("Invalid W3 metric")
        stats[metric] = {c:dict(median=median(v),minimum=min(v),maximum=max(v)) for c,v in values.items()}
        stats[metric]["spark_minus_polars"] = paired([s-p for s,p in zip(values["spark"],values["polars"])])
    return stats


def evidence(exp, job, filename):
    path = Path(job["evidence"]["path"]).resolve()
    if (job["status"]!="passed" or path.parent.parent!=exp/"runs" or path.name!=filename
            or digest(path)!=job["evidence"]["sha256"]):
        raise ValueError("Invalid W3 trial proof")
    return path


def report(exp, queue):
    def read(path):
        return json.loads(path.read_bytes())
    state = read(exp/(queue+".json"))
    plan_path = exp/(queue+"_plan.json")
    spec = read(plan_path)
    core = state["source_sha256"]
    if (digest(plan_path)!=state["plan_sha256"] or spec["source_sha256"]!=core
            or state["phase"]!="gate_queue_complete_remaining_plan_pending" or len(state["steps"])!=20
            or digest(exp/"comparison_protocol_v1.json")!=spec["protocol_sha256"]):
        raise ValueError("Incomplete W3 cohort")
    baseline = load_checked(exp/"runs/P1-bulk-polars-182129-908b15",core)
    reference = read(exp/"datasets"/DATASET/"manifest.json")
    rows = []
    for name,engine,rep in schedule(queue):
        job = state["steps"][name]
        path = evidence(exp,job,"result.json")
        check = state["steps"][name+"_check"]
        home = path.parent
        if evidence(exp,check,"worker_validation.json").parent!=home:
            raise ValueError("Wrong W3 check parent")
        r = load_checked(home,core)
        if (r["trial_id"]!=home.name or r["workload"]!=DATASET or r["candidate"]!=engine or
                r["dataset_sha256"]!=reference["raw_sha256"] or r["repetition"]!=rep or
                r["cache_profile"]!="cold" or r["correctness"]!=baseline["correctness"] or
                r["auxiliary_manifest_sha256"]!=digest(exp/"auxiliary_manifest.json") or
                r["comparison_protocol_sha256"]!=spec["protocol_sha256"] or r["input_rows"]!=238106
                or r["kafka_committed"]!=238106 or not r["replay_unchanged"]
                or r["evidence_capacity"]["host_free_bytes"]<RESERVE):
            raise ValueError("W3 input, profile or correctness mismatch")
        for file,checksum in spec["hashes"].items():
            if file.startswith("processors/"):
                actual = r["processor_source_sha256"][Path(file).name]
            else:
                actual = r["harness_sha256"][file]
            if actual!=checksum:
                raise ValueError("Frozen harness mismatch: "+file)
        direct = read(home/"direct_reference_validation.json")
        gold = read(home/"gold_reference_validation.json")
        if (direct["rows"]!=237868 or direct["different_rows"] or direct["known_invalid_rows_checked"]!=238
                or not gold["full_silver_gate"] or not all(gold[m]["passed"] for m in ("batch","stream"))):
            raise ValueError("Incomplete independent business validation")
        resources = home/"resources.json"
        rows.append(dict(candidate=engine,rep=rep,trial=home.name,result_sha256=digest(path),
                         worker_sha256=check["evidence"]["sha256"],resource_sha256=digest(resources),
                         attempts=len(job["attempts"]),check_attempts=len(check["attempts"]),
                         **completed_attempts(exp,queue,name,job,max(RESERVE,spec["minimum_host_free_bytes"])),
                         timing=timing(r,read(resources))))
    return dict(status="passed",core_sha256=core,workload=DATASET,correctness=baseline["correctness"],
                trials=rows,metrics=summarize(rows),ranking_eligible=False,
                scope="Cold W3 processing. Cgroup peak includes replay. Review retries and resource logs before selection.")


if __name__=="__main__":
    exp = current(sys.argv[1]).resolve()
    result = report(exp,sys.argv[2])
    with (exp/(sys.argv[2]+"_report.json")).open("x",encoding="utf8") as out:
        json.dump(result,out,indent=2)
