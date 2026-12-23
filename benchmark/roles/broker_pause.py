"""Resume only a user-interrupted, unexported bulk trial with a stopped broker."""
import json
from pathlib import Path
import re
import subprocess

import psutil
from experiment import digest


def interrupted(exp, queue, state, names):
    trial = state["phase"]
    if (not re.fullmatch(r"p4_bulk50_n5_v\d+",queue)
            or not re.fullmatch(r"bulk50_(?:kafka|redis512|redis1)_r[1-5]",trial)
            or trial not in names or names.index(trial)%4!=1
            or set(state["steps"])!=set(names[:names.index(trial)+1])):
        raise ValueError("Not an interrupted W2 measurement")
    step = state["steps"][trial]
    started = state["steps"][trial+"_start"]
    if (step["status"]!="running" or started["status"]!="passed"
            or len(step["attempts"])!=1 or len(started["attempts"])!=1):
        raise ValueError("Unexpected paused trial state")
    attempt, = step["attempts"]
    if "exit_code" in attempt or "evidence" in step:
        raise ValueError("Refusing to retry a completed process")
    log = Path(attempt["log"])
    if log.resolve()!=exp/f"{queue}-{trial}-1.log" or log.is_symlink():
        raise ValueError("Unexpected trial log")
    evidence = started["evidence"]
    path = exp/"broker_series"/queue/(trial+"_start.json")
    if path!=Path(evidence["path"]) or path.resolve()!=path:
        raise ValueError("Unsafe broker receipt")
    return trial,path,dict(trial=trial,start_sha256=evidence["sha256"],log_sha256=digest(log))


def prepare(exp, plan, state, backup):
    queue = plan["id"]
    trial,path,audit = interrupted(exp,queue,state,[j["name"] for j in plan["jobs"]])
    if state.get("user_pause") or not plan.get("producer_control"):
        raise ValueError("Expected first paused control trial")
    step = state["steps"][trial]
    attempt = step["attempts"][0]
    if psutil.pid_exists(attempt["pid"]) and psutil.Process(attempt["pid"]).create_time()==attempt["pid_creation"]:
        raise RuntimeError("Worker is still live")
    from gate_queue import newly_written
    if any(newly_written(p,attempt) for p in (exp/"runs").glob("*/result.json")):
        raise ValueError("Retained output needs inspection")
    if digest(path)!=audit["start_sha256"]:
        raise ValueError("Broker start receipt changed")
    info = json.loads(path.read_bytes())
    if subprocess.check_output(["docker","ps","-q","--filter","label=com.docker.compose.project=news-role-benchmark"]).strip():
        raise RuntimeError("Benchmark service still running")
    server, = json.loads(subprocess.check_output(["docker","inspect",info["container"]]))
    if server["State"]["Status"]!="exited" or server["State"]["StartedAt"]!=info["started_at"]:
        raise RuntimeError("Original broker is not stopped or was reused")
    saved = path.with_suffix(".paused.json")
    if saved.exists():
        raise FileExistsError(saved)
    audit.update(backup_sha256=digest(backup),saved_start=str(saved))
    state["user_pause"]=audit
    for key in (trial+"_start",trial):
        state["steps"][key]["status"]="interrupted"
        state["steps"][key].pop("evidence",None)
    path.rename(saved)
