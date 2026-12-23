"""Read-only W3 resume audit. Only accept disk refusals before broker startup."""
import json
from pathlib import Path
import re

from experiment import core_fingerprint, digest
from checked_trial import load_checked
from full_history_series import HERE, RESERVE, schedule


def refusal(exp, queue, name, job, minimum):
    if job["status"] != "failed" or "evidence" in job or not job["attempts"]:
        raise ValueError("Expected a failed preflight with no result")
    if list(exp.glob(f"{queue}_{name}_*.json")):
        raise ValueError("W3 broker startup receipt exists")
    results = {str(p) for p in (exp/"runs").glob("*/result.json")}
    return refusal_logs(exp,queue,name,job["attempts"],minimum,results)


def refusal_logs(exp, queue, name, attempts, minimum, results):
    logs = []
    for number, attempt in enumerate(attempts,1):
        path = exp/f"{queue}-{name}-{number}.log"
        if (attempt["command"][1:] != ["benchmark/roles/full_history_series.py", str(exp), queue, name]
                or not attempt.get("exit_code") or Path(attempt["log"]) != path
                or path.resolve() != path or results != set(attempt["before"])):
            raise ValueError("Unverified W3 invocation or changed outputs")
        lines = path.read_text(encoding="utf-8",errors="replace").strip().splitlines()
        match = re.fullmatch(r"OSError: Insufficient W3 disk space: ([0-9]+) bytes free", lines[-1]) if lines else None
        if (not match or int(match[1]) >= minimum or len(lines)<3
                or "full_history_series.py" not in lines[-3] or not lines[-3].endswith("in preflight")
                or 'raise OSError(f"Insufficient W3 disk space:' not in lines[-2]):
            raise ValueError("Missing W3 preflight disk refusal")
        logs.append(dict(free_bytes=int(match[1]), log_sha256=digest(path)))
    return logs


def recovered_worker(exp, queue, name, job, receipt_path, receipt):
    """Require Docker wait, the original host log and exact worker output after owner loss."""
    from full_history_series import DATASET, EXPECTED_BASE
    attempt = job["attempts"][-1]
    records = list(exp.glob(f"recovery_news-role-benchmark-worker-q-{name}-*.json"))
    if len(records)!=1 or "exit_code" in attempt:
        raise ValueError("Expected a single recovered Docker worker and interrupted host")
    path = records[0]
    proof = json.loads(path.read_bytes())
    worker = path.stem.removeprefix("recovery_")
    engine, rep = next((c,r) for n,c,r in schedule(queue) if n==name)
    command = ["python","benchmark/roles/bulk_trial.py","--experiment",
               "/project/data_artifacts/architecture_benchmark/"+exp.name,"--dataset",DATASET,
               "--processor",engine,"--repetition",str(rep),"--cache-profile","cold"]
    host_log = exp/f"{queue}-{name}-{len(job['attempts'])}.log"
    log = path.with_suffix(".log")
    if (proof["name"]!=worker or proof["command"]!=command or proof["image"]!=EXPECTED_BASE
            or receipt["worker_image"]!=EXPECTED_BASE or proof["receipt"]!=receipt
            or proof["receipt_sha256"]!=digest(receipt_path) or proof["exit_code"]!=0
            or proof["log_exit"]!=0 or proof["stopped"] is not True
            or proof["log_sha256"]!=digest(log) or proof["observed"]>=proof["finished"]
            or not re.fullmatch("[a-f0-9]{64}",proof["id"])
            or attempt["command"][1:]!=["benchmark/roles/full_history_series.py",str(exp),queue,name]
            or Path(attempt["log"])!=host_log or worker+" Created" not in host_log.read_text(errors="replace")):
        raise ValueError("Invalid recovered W3 lifecycle")
    result_path = Path(job["evidence"]["path"])
    result = json.loads(result_path.read_bytes())
    if (result_path.resolve().parent.parent!=exp/"runs" or str(result_path) in attempt["before"]
            or digest(result_path)!=job["evidence"]["sha256"] or result["status"]!="passed"
            or result["runtime"]["container_hostname"]!=proof["id"][:12]
            or result["candidate"]!=engine or result["repetition"]!=rep
            or not any(json.loads(line)==result for line in log.read_bytes().splitlines()
                       if line.startswith(b'{"trial_id":'))):
        raise ValueError("Recovered worker output mismatch")
    return dict(recovered_worker_sha256=digest(path),host_observation_interrupted=True)


def completed_attempts(exp, queue, name, job, minimum):
    attempts = job["attempts"]
    receipts = list(exp.glob(f"{queue}_{name}_*.json"))
    if len(receipts)!=1 or job["status"]!="passed" or not attempts:
        raise ValueError("Expected one successful W3 launch")
    receipt = json.loads(receipts[0].read_bytes())
    extra = {}
    if job.get("adopted_retained_output") and receipt["phase"]=="measuring":
        extra = recovered_worker(exp,queue,name,job,receipts[0],receipt)
    elif (attempts[-1].get("exit_code")!=0 or job.get("adopted_retained_output")
          or receipt["phase"]!="measured" or receipt["stopped"] is not True):
        raise ValueError("Unverified W3 completion")
    if receipt["step"]!=name or receipt["free_before"]<minimum:
        raise ValueError("Invalid W3 broker lifecycle")
    logs = refusal_logs(exp,queue,name,attempts[:-1],minimum,set(attempts[-1]["before"]))
    return dict(measurement_attempts=1, preflight_refusals=logs, broker_receipt_sha256=digest(receipts[0]), **extra)


def audit(exp, queue):
    from full_history_report import evidence
    if not re.fullmatch(r"p1_full_history_v[0-9]+",queue):
        raise ValueError("Invalid W3 queue")
    plan = exp/(queue+"_plan.json")
    spec = json.loads(plan.read_bytes())
    state = json.loads((exp/(queue+".json")).read_bytes())
    core = core_fingerprint()
    names = [n+s for n,_,_ in schedule(queue) for s in ("","_check")]
    phase = state["phase"]
    if (spec["id"]!=queue or state["plan_sha256"]!=digest(plan)
            or state["source_sha256"]!=core or spec["source_sha256"]!=core
            or any(digest(HERE/k)!=v for k,v in spec["hashes"].items())
            or [j["name"] for j in spec["jobs"]]!=names or phase not in names[::2]
            or set(state["steps"])!=set(names[:names.index(phase)+1])):
        raise ValueError("Unexpected W3 queue state")
    steps = state["steps"]
    verified = []
    for name,engine,rep in schedule(queue):
        if name == phase:
            break
        trial = evidence(exp,steps[name],"result.json").parent
        if evidence(exp,steps[name+"_check"],"worker_validation.json").parent != trial:
            raise ValueError("Mismatched W3 trial verification")
        result = load_checked(trial,core)
        if (result["candidate"]!=engine or result["repetition"]!=rep or
                result["kafka_committed"]!=238106 or not result["replay_unchanged"]):
            raise ValueError("Unverified earlier W3 measurement")
        verified.append(trial.name)
    minimum = max(RESERVE, spec["minimum_host_free_bytes"])
    return dict(step=phase, verified=verified, minimum_bytes=minimum,
                refusals=refusal(exp,queue,phase,steps[phase],minimum))
