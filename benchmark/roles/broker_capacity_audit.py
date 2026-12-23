"""Audit a disk refusal before startup or a separately documented user pause.

Never accept repeated measurements, changed prior results, or a broker failure
as a disk-capacity interruption. Each controller needs its own observation.
"""
import json
from pathlib import Path
import re

from experiment import digest


def controllers(exp, queue, final, jobs):
    history = [final]
    seen = set()
    refusals = []
    names = [job["name"] for job in jobs]
    while "prior_attempt" in history[-1]:
        state = history[-1]
        path = Path(state["prior_attempt"])
        if (path.resolve()!=path or path.parent!=exp or path in seen or
                not re.fullmatch(re.escape(queue)+r"-before-[0-9]{12}.json",path.name)):
            raise ValueError("Invalid queue backup")
        seen.add(path)
        prior = json.loads(path.read_bytes())
        if any(prior[k]!=final[k] for k in ("source_sha256","plan_sha256")):
            raise ValueError("Different resumed plan or source")
        step = prior["phase"]
        if state.get("user_pause") and state["user_pause"].get("trial")==step:
            from broker_pause import interrupted
            trial,receipt,audit = interrupted(exp,queue,prior,names)
            saved = receipt.with_suffix(".paused.json")
            audit.update(backup_sha256=digest(path),saved_start=str(saved))
            if (audit!=state["user_pause"] or saved.resolve()!=saved
                    or digest(saved)!=audit["start_sha256"]):
                raise ValueError("Invalid user pause receipt")
            for key,old in prior["steps"].items():
                new = state["steps"][key]
                if key in (trial,trial+"_start"):
                    if new["attempts"][:1]!=old["attempts"] or len(new["attempts"])!=2:
                        raise ValueError("Unexpected paused attempt history")
                    if new["attempts"][1]["log"]==old["attempts"][0]["log"]:
                        raise ValueError("Paused log overwritten")
                elif old["status"]!="passed" or old!=new:
                    raise ValueError("Earlier result changed after pause")
            if json.loads(receipt.read_bytes())["started_at"]==json.loads(saved.read_bytes())["started_at"]:
                raise ValueError("Broker was not restarted")
            audit["saved_start"] = saved.relative_to(exp).as_posix()
            refusals.append(dict(step=trial,reason="user_pause",**audit))
            history.append(prior)
            continue
        if step not in names or not step.endswith("_start") or names.index(step)%4:
            raise ValueError("Refusal outside the pre-start phase")
        expected = names[:names.index(step)+1]
        if set(prior["steps"])!=set(expected):
            raise ValueError("Unexpected work after refusal")
        for name in expected[:-1]:
            previous = prior["steps"][name]
            if previous["status"]!="passed" or previous!=state["steps"][name]:
                raise ValueError("Earlier result changed on resume")
        failed = prior["steps"][step]
        attempts = failed["attempts"]
        if (failed["status"]!="failed" or not attempts or not attempts[-1]["exit_code"]
                or state["steps"][step]["attempts"][:len(attempts)]!=attempts):
            raise ValueError("Missing failed startup history")
        last = attempts[-1]
        log = Path(last["log"])
        if (log.resolve()!=log or log.parent!=exp or log.name!=f"{queue}-{step}-{len(attempts)}.log"
                or last["command"][-3:]!=[queue,step[:-6],"start"]):
            raise ValueError("Unexpected startup log or command")
        trace = log.read_text(encoding="utf-8",errors="replace").strip().splitlines()
        if (len(trace)<3 or trace[-1]!="AssertionError"
                or trace[-2].strip()!="assert shutil.disk_usage(exp).free > 8*1024**3"
                or "broker_series.py" not in trace[-3]):
            raise ValueError("Not a verified disk preflight refusal")
        refusals.append(dict(step=step,attempt=len(attempts),log_sha256=digest(log),backup_sha256=digest(path)))
        history.append(prior)
    if len({(s["pid"],s["pid_creation"]) for s in history})!=len(history):
        raise ValueError("Repeated controller identity")
    for name in names:
        job = final["steps"][name]
        retries = retry_count(name,refusals)
        if (len(job["attempts"])!=1+retries or job["attempts"][-1]["exit_code"]!=0
                or job["status"]!="passed" or job.get("adopted_retained_output")):
            raise ValueError("Unverified repeat or incomplete measurement")
    return history[::-1],refusals[::-1]


def retry_count(name,interruptions):
    return sum(item["step"]==name or
               (item.get("reason")=="user_pause" and item["step"]+"_start"==name)
               for item in interruptions)
