"""Read-only sizing for the active large cohorts based on validated local exports."""
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sys

from artifact_io import native_path
from checked_trial import load_checked
from compact_gold_copies import logical_path
from experiment import core_fingerprint, current, digest
from verified_cache_inventory import physical

QUEUES = ("p4_bulk50_n5_v3", "p4_bulk50_n5_v4", "p1_full_history_v1")


def footprint(exp, home, source):
    result = load_checked(home, source)
    metadata = json.loads((home/"artifact_archive.json").read_bytes())
    archive = exp/"exports"/(home.name+".evidence.zip")
    if (result["trial_id"] != home.name or archive.is_symlink()
            or metadata["archive_relative_to_experiment"] != archive.relative_to(exp).as_posix()
            or metadata["bytes"] != archive.stat().st_size):
        raise ValueError("Archive mismatch")
    seen, total, shared = set(), 0, 0
    root = native_path(home)
    for path in root.rglob("*"):
        if path.is_symlink():
            raise ValueError("Unexpected symlink")
        if not path.is_file():
            continue
        stat = path.stat()
        identity = (stat.st_dev, stat.st_ino)
        allocation = physical(logical_path(path))
        if identity in seen:
            shared += allocation
        else:
            seen.add(identity)
            total += allocation
    # Future hydration creates independent copies even where old paths share bytes.
    compressed = physical(archive)
    return dict(trial=home.name, workload=result["workload"], archive_bytes=compressed,
                hydrated_bytes=total, shared_bytes=shared, estimated_new_bytes=total+shared+compressed)


def project(free, cohorts):
    rows = []
    for queue, remaining, reserve, per_trial in cohorts:
        if per_trial <= 0 or reserve <= 0 or remaining < 0:
            raise ValueError("Invalid capacity input")
        # The guard is applied before each new trial, including the last one.
        need = reserve + (remaining-1)*per_trial if remaining else 0
        feasible = 0 if free < reserve else min(remaining, 1+(free-reserve)//per_trial)
        rows.append(dict(queue=queue, remaining=remaining, reserve_bytes=reserve,
                         estimated_bytes_per_trial=per_trial, estimated_start_free=free,
                         estimated_additional_bytes_needed=max(0,need-free) if remaining else 0,
                         estimated_starts_before_guard=feasible))
        free -= remaining*per_trial
    return rows


def forecast(exp):
    source = core_fingerprint()
    if source != json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]:
        raise ValueError("Business core changed")
    state = json.loads((exp/(QUEUES[0]+".json")).read_bytes())
    homes = [exp/"runs"/"P1-bulk-polars-182129-908b15"]
    samples = []
    for name, step in state["steps"].items():
        if not name.endswith("_stop") or step["status"] != "passed":
            continue
        proof = state["steps"][name[:-5]]["evidence"]
        path = Path(proof["path"]).resolve()
        if path.parent.parent != exp/"runs" or digest(path) != proof["sha256"]:
            raise ValueError("Invalid sample path or hash")
        homes.append(path.parent)
    for home in homes:
        samples.append(footprint(exp,home,source))
    cohorts = []
    for queue in QUEUES:
        plan = exp/(queue+"_plan.json")
        spec = json.loads(plan.read_bytes())
        marker = exp/(queue+".json")
        progress = json.loads(marker.read_bytes()) if marker.exists() else {}
        if progress and progress["plan_sha256"] != digest(plan):
            raise ValueError("Different queue plan")
        jobs = [j for j in spec["jobs"] if j["output"].get("file") == "result.json"]
        workload, = {j["output"]["expected"]["workload"] for j in jobs}
        size = max(s["estimated_new_bytes"] for s in samples if s["workload"] == workload)
        done = sum(progress.get("steps",{}).get(j["name"]+"_check",{}).get("status") == "passed"
                   for j in jobs)
        cohorts.append((queue,len(jobs)-done,spec.get("minimum_host_free_bytes",8*1024**3),size))
    free = shutil.disk_usage(exp).free
    return dict(at=datetime.now(timezone.utc).isoformat(), host_free_bytes=free,
                samples=samples, forecast=project(free,cohorts),
                scope="Host exports only. Assumes largest sampled allocation per workload and independent copies. "
                      "Excludes Docker growth, intervening jobs and other disk users. No bytes reclaimed.")


if __name__ == "__main__":
    value = forecast(current(sys.argv[1]).resolve())
    with Path(sys.argv[2]).open("x",encoding="utf-8") as stream:
        json.dump(value, stream, indent=2)
