"""Audit a failed legacy control separately from completed pressure measurements."""
import json
from pathlib import Path
import re
import subprocess
from zipfile import ZipFile

from broker_series import FILES, WORKLOADS, details, plan
from experiment import core_fingerprint, digest
from a2.config import atomic_json


ORIGINAL = "p4_pressure_n5_v1"
CONTROL = "pressure_redis1_r1"
RECEIPT = "pressure_redis1_r1_timeout.json"
PAUSE = "pause_pressure_2212_2105.json"


def paused_control(exp):
    """Keep a user interruption separate from a measured timeout or completion."""
    state = json.loads((exp/(ORIGINAL+".json")).read_bytes())
    pause = json.loads((exp/PAUSE).read_bytes())
    heartbeat = pause["last_heartbeat"]
    job = state["steps"][CONTROL]
    attempt, = job["attempts"]
    start = state["steps"][CONTROL+"_start"]["evidence"]
    path = exp/"broker_series"/ORIGINAL/(CONTROL+"_start.json")
    ack, end = map(int,pause["ack_end"])
    if (not pause["user_pause"] or state["phase"]!=CONTROL or job["status"]!="failed"
            or attempt["exit_code"]!=137 or "evidence" in job
            or state["source_sha256"]!=core_fingerprint()
            or digest(exp/(ORIGINAL+"_plan.json"))!=state["plan_sha256"]
            or Path(start["path"])!=path or start["sha256"]!=digest(path)
            or json.loads(path.read_bytes())["container"]!=pause["broker"]
            or not re.fullmatch("role-p4-[a-f0-9]{32}",heartbeat["topic"])
            or heartbeat["run_id"]!="P4-redis1-live-"+heartbeat["topic"][-12:]
            or end!=10000 or not 0<heartbeat["counts"]["messages"]<=ack<end):
        raise ValueError("Invalid pressure interruption")
    return dict(outcome="user_pause",trial=heartbeat["run_id"],ack=ack,end=end,
                pause_sha256=digest(exp/PAUSE),ranking_eligible=False)


def paired_plan(exp):
    base = plan("pressure","p3_sql_atomicity_v1",3)
    base["jobs"] = [j for j in base["jobs"] if not j["name"].startswith("pressure_redis1_")]
    base["separate_control"] = paused_control(exp)
    base["scope"] += " Matched 512-message limits. Legacy Redis1 runs separately."
    return base


def validate_failure(row, source, hashes):
    expected = dict(status="failed", candidate="redis1", series=True,
                    processor="polars", profile="P4-live", purpose="broker", repetition=1,
                    workload=WORKLOADS["pressure"][1], input_rows=10000, rate=50,
                    batch_limit=1, core_sha256=source, business_source_unchanged=True,
                    production_pointer_unchanged=True, ranking_eligible=False,
                    error="TimeoutError('Broker trial exceeded one hour')")
    if (any(row.get(k)!=v for k,v in expected.items()) or set(hashes)!=set(FILES)
            or any(row["harness_sha256"][f]!=v for f,v in hashes.items())
            or not re.fullmatch("role-p4-[0-9a-f]{32}",row["topic"])
            or row["trial_id"]!="P4-redis1-live-"+row["topic"][-12:]):
        raise ValueError("Not a verified single-message pressure timeout")


def validate_backlog(counts):
    if (counts["end"]!=10000 or counts["pending"]!=0 or not 0<counts["ack"]<10000
            or counts["ready"]!=10000-counts["ack"]):
        raise ValueError("Unexpected timeout offsets")


def audit(exp):
    read = lambda p: json.loads(p.read_bytes())
    state = read(exp/(ORIGINAL+".json"))
    frozen = exp/(ORIGINAL+"_plan.json")
    job = state["steps"][CONTROL]
    if (state["phase"]!=CONTROL or state["plan_sha256"]!=digest(frozen)
            or state["source_sha256"]!=core_fingerprint() or job["status"]!="failed"
            or len(job["attempts"])!=1):
        raise ValueError("Wrong stopped queue or changed inputs")
    attempt, = job["attempts"]
    log = exp/(ORIGINAL+"-"+CONTROL+"-1.log")
    if (attempt["exit_code"]!=1 or log!=Path(attempt["log"])
            or "TimeoutError: Broker trial exceeded one hour" not in log.read_text(errors="replace")):
        raise ValueError("Missing timeout trace")
    # Identify the container's trial from its preserved result and frozen start log.
    results = []
    for path in (exp/"runs").glob("P4-redis1-live-*/result.json"):
        if str(path) in attempt["before"]:
            continue
        row = read(path)
        if row.get("workload")==WORKLOADS["pressure"][1] and row.get("repetition")==1:
            results.append(path)
    path, = results
    row = read(path)
    validate_failure(row,state["source_sha256"],read(frozen)["hashes"])
    meta = read(path.parent/"artifact_archive.json")
    archive = exp/"exports"/(row["trial_id"]+".evidence.zip")
    if (archive.resolve()!=archive or path.parent.name!=row["trial_id"]
            or meta["archive_relative_to_experiment"]!=archive.relative_to(exp).as_posix()
            or digest(archive)!=meta["sha256"]
            or row["dataset_sha256"]!=read(exp/"datasets"/row["workload"]/"manifest.json")["raw_sha256"]):
        raise ValueError("Wrong timeout archive")
    with ZipFile(archive) as z:
        if z.read("result.json")!=path.read_bytes():
            raise ValueError("Changed failed result")
        heartbeat = json.loads(z.read("runtime/live_status.json"))
    start = state["steps"][CONTROL+"_start"]["evidence"]
    proof = Path(start["path"])
    if (proof!=exp/"broker_series"/ORIGINAL/(CONTROL+"_start.json") or digest(proof)!=start["sha256"]
            or heartbeat["run_id"]!=row["trial_id"] or heartbeat["topic"]!=row["topic"]):
        raise ValueError("Wrong trial/queue linkage")
    return dict(trial=row["trial_id"], topic=row["topic"], result_sha256=digest(path),
                archive_sha256=meta["sha256"], queue_sha256=digest(exp/(ORIGINAL+".json")),
                log_sha256=digest(log), source=state["source_sha256"], broker=read(proof),
                messages=heartbeat["counts"]["messages"], outcome="timed_out", limit_s=3600,
                ranking_eligible=False)


def finish(exp):
    from evict_journal_copies import require_idle
    require_idle(exp)
    evidence = audit(exp)
    path = exp/RECEIPT
    broker = evidence["broker"]
    cid = broker["container"]
    server = details(cid)
    labels = server["Config"]["Labels"]
    if (path.exists() or server["Id"]!=cid or server["Image"]!=broker["image_id"]
            or server["State"]["StartedAt"]!=broker["started_at"] or not server["State"]["Running"]
            or labels["com.docker.compose.project"]!="news-role-benchmark"
            or labels["com.docker.compose.service"]!="p4-list"):
        raise ValueError("Not the original active benchmark Redis")
    counts = {}
    for key in ("ack","end","pending","ready"):
        command = "GET" if key in ("ack","end") else "LLEN"
        counts[key] = int(subprocess.check_output(
            ["docker","exec",cid,"redis-cli","--raw",command,"{"+evidence["topic"]+"}:"+key]))
    validate_backlog(counts)
    if counts["ack"]!=evidence["messages"]:
        raise ValueError("Broker and journal disagree")
    require_idle(exp)
    subprocess.run(["docker","stop","--timeout","20",cid],check=True)
    if details(cid)["State"]["Running"]:
        raise RuntimeError("Redis did not stop")
    atomic_json(path,dict(evidence,counts=counts,stopped=True))


def pressure_plan(exp):
    proof = json.loads((exp/RECEIPT).read_bytes())
    validate_backlog(proof["counts"])
    if (proof!=dict(audit(exp),counts=proof["counts"],stopped=True)
            or proof["messages"]!=proof["counts"]["ack"]):
        raise ValueError("Invalid timeout proof")
    base = plan("pressure","p3_sql_atomicity_v1",2)
    base["jobs"] = [j for j in base["jobs"] if not j["name"].startswith("pressure_redis1_")]
    base["legacy_timeout_sha256"] = digest(exp/RECEIPT)
    base["scope"] += " Separate Redis1 timeout. Compare only complete Kafka and Redis512 pairs."
    return base
