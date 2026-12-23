"""Read-only progress and wall-time budget for one P4 series, including post-checks."""
import argparse
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import re
from statistics import median

import psutil
from experiment import current, digest


def forecast(jobs, steps, now):
    """Use only observed, successful complete cycles of the same profile and candidate."""
    history = defaultdict(list)
    remaining = defaultdict(int)
    active_since = {}
    finished = []
    for offset in range(0, len(jobs), 4):
        group = jobs[offset:offset+4]
        trial = group[1]["name"]
        if [job["name"] for job in group] != [trial+s for s in ("_start", "", "_check", "_stop")]:
            raise ValueError("Unexpected trial phases")
        backend = group[1]["output"]["expected"]["candidate"]
        stages = [steps.get(job["name"], {}) for job in group]
        if any(s.get("status") == "failed" for s in stages):
            raise ValueError("No time forecast for a failed series")
        if not all(s.get("status") == "passed" for s in stages):
            remaining[backend] += 1
            if stages[0].get("attempts"):
                active_since[backend] = datetime.fromisoformat(stages[0]["attempts"][0]["started_at"])
            continue
        attempts = [s["attempts"][-1] for s in stages]
        if any(t["exit_code"] != 0 for t in attempts):
            raise ValueError("Inconsistent series status")
        start = datetime.fromisoformat(attempts[0]["started_at"])
        end = datetime.fromisoformat(attempts[-1]["finished_at"])
        elapsed = (end - start).total_seconds()
        if elapsed <= 0:
            raise ValueError("Invalid cycle interval")
        history[backend].append(elapsed)
        finished.append(trial)
    estimates = {}
    missing = []
    for backend in sorted(set(remaining) | set(history)):
        samples = history[backend]
        if not samples:
            missing.append(backend)
            continue
        active_s = (now-active_since[backend]).total_seconds() if backend in active_since else 0
        per_trial = median(samples)
        pending = remaining[backend]
        estimates[backend] = dict(samples_s=samples, median_cycle_s=per_trial, pending=pending,
                                  remaining_s=per_trial*pending-min(max(active_s, 0), per_trial))
    budget = None if missing else sum(row["remaining_s"] for row in estimates.values())
    return dict(completed=finished, total=len(jobs)//4, by_candidate=estimates,
                missing_history=missing, estimated_remaining_s=budget,
                projected_end=(now+timedelta(seconds=budget)).isoformat() if budget is not None else None)


def inspect(exp, queue):
    if not re.fullmatch(r"p4_(regular|pressure|bulk10|bulk50)_n5_v\d+", queue):
        raise ValueError("Expected P4 performance series")
    state = json.loads((exp / (queue+".json")).read_bytes())
    spec = exp / (queue+"_plan.json")
    if digest(spec) != state["plan_sha256"]:
        raise ValueError("Series plan changed")
    now = datetime.now(timezone(timedelta(hours=7)))
    jobs = json.loads(spec.read_bytes())["jobs"]
    snapshot = forecast(jobs, state["steps"], now)
    if len(snapshot["completed"]) < snapshot["total"]:
        owner = psutil.Process(state["pid"])
        if owner.create_time() != state["pid_creation"] or "gate_queue.py" not in " ".join(owner.cmdline()):
            raise RuntimeError("Queue no longer has its original owner")
    for item in snapshot["completed"]:
        for suffix in ("_start", "", "_check", "_stop"):
            proof = state["steps"][item+suffix]["evidence"]
            path = Path(proof["path"]).resolve()
            if not path.is_relative_to(exp) or digest(path) != proof["sha256"]:
                raise ValueError("Missing or changed evidence")
    return dict(snapshot, observed_at=now.isoformat(), phase=state["phase"], queue=queue,
                plan_sha256=state["plan_sha256"],
                scope="Observed start through broker stop, including packaging and validation. "
                      "Excludes downstream queues, unexpected faults, retries and host interruptions.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment")
    parser.add_argument("--queue", required=True)
    args = parser.parse_args()
    print(json.dumps(inspect(current(args.experiment).resolve(), args.queue), indent=2))
