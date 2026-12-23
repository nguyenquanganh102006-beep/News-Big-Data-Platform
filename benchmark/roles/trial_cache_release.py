"""Idle-only retirement of reproducible private, post-validation W2/W3 caches.

Default is read-only. Never touches input datasets, canonical results, archives,
production files, shared copies, or the W3 source used by downstream trials.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path, PurePosixPath
import shutil
from uuid import uuid4

from artifact_io import native_path
from checked_trial import load_checked
from experiment import current, core_fingerprint, digest
from a2.config import atomic_json
from evict_journal_copies import require_idle
from restore_trial_cache import trial_folder
from verified_cache_inventory import inspect_trial, eligible

PROTECTED = "P1-bulk-polars-182129-908b15"
CACHE_WORKLOADS = frozenset({
    "W2-10000-s20261201-frozen-v1", "W2-50000-s20261201-frozen-v1",
    "W3-238106-s20261201-frozen-v1",
})


def candidates(exp, home, core):
    if home.name==PROTECTED or trial_folder(exp,home.name)!=home:
        raise ValueError("Protected or foreign trial")
    result = load_checked(home,core)
    if result.get("workload") not in CACHE_WORKLOADS:
        raise ValueError("Only private large benchmark trials are eligible")
    if (exp/"exports").resolve()!=exp/"exports":
        raise ValueError("Archive location changed")
    marker = home/"artifact_hydrated.json"
    if marker.is_symlink() or marker.resolve()!=marker or marker.stat().st_nlink!=1:
        raise ValueError("Invalid hydration marker")
    report = inspect_trial(exp,home,core)
    report["copies"] = [item for item in report["copies"] if eligible(item["file"])
                        and PurePosixPath(item["file"]).name in ("journal.duckdb","provisional.duckdb")]
    return report


def release(exp,home,core,apply=False):
    if apply:
        require_idle(exp)
    audit = candidates(exp,home,core)
    if not apply or not audit["copies"]:
        return dict(audit,status="verified_only")
    token = uuid4().hex
    marker = home/"artifact_hydrated.json"
    backup = native_path(home/("artifact_hydrated_before_release_"+token+".json"))
    record = native_path(home/("private_cache_release_"+token+".json"))
    if backup.exists() or record.exists():
        raise FileExistsError("Refusing to replace prior audit")
    require_idle(exp)
    if core_fingerprint()!=core:
        raise ValueError("Core changed")
    audit.update(status="prepared",marker_backup=backup.name,removed=[],
                 restore="restore_trial_cache.py --restore-missing",core_sha256=core)
    atomic_json(record,audit)
    native_path(marker).rename(backup)
    try:
        for item in audit["copies"]:
            path = home.joinpath(*PurePosixPath(item["file"]).parts)
            io = native_path(path)
            if (not eligible(item["file"]) or path.resolve()!=path or io.stat().st_nlink!=1
                    or digest(io)!=item["sha256"]):
                raise ValueError("Cache changed since inspection")
            io.unlink()
            audit["removed"].append(item["file"])
            atomic_json(record,audit)
        audit["status"]="released"
    except BaseException as exc:
        audit.update(status="incomplete",error=repr(exc))
        raise
    finally:
        audit["finished_at"]=datetime.now(timezone.utc).isoformat()
        atomic_json(record,audit)
    return audit


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment",required=True)
    parser.add_argument("--trial",action="append",required=True)
    parser.add_argument("--apply",action="store_true")
    parser.add_argument("--target-free-gib",type=int)
    args=parser.parse_args()
    exp=current(args.experiment).resolve()
    core=core_fingerprint()
    if core!=json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]:
        raise ValueError("Unknown experiment")
    if args.apply and (not args.target_free_gib or args.target_free_gib<1):
        parser.error("Specify a positive target for an applied release")
    for trial in dict.fromkeys(args.trial):
        if args.apply and shutil.disk_usage(exp).free>=args.target_free_gib*2**30:
            break
        print(json.dumps(release(exp,trial_folder(exp,trial),core,args.apply)),flush=True)
