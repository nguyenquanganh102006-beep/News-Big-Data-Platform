"""Verify, restore or release only a private W2/W3 streaming UI inspection copy."""
import argparse
from hashlib import sha256
import json
import os
import re
from uuid import uuid4
from zipfile import ZipFile

from a2.config import atomic_json
from artifact_io import native_path
from compact_gold_copies import allocated_bytes
from evict_journal_copies import require_idle
from experiment import current, core_fingerprint, digest
from restore_trial_cache import archive_for, trial_folder
from trial_cache_release import CACHE_WORKLOADS, PROTECTED


def transfer(archive, member, path, restore=False):
    hasher = sha256()
    with ZipFile(archive) as bundle:
        if bundle.namelist().count(member)!=1:
            raise ValueError("Missing or ambiguous inspection copy")
        with bundle.open(member) as src:
            for block in iter(lambda:src.read(1024**2),b""):
                hasher.update(block)
        checksum = hasher.hexdigest()
        if restore:
            if path.exists():
                raise FileExistsError(path)
            stage = path.with_name(uuid4().hex+".tmp")
            with bundle.open(member) as src, stage.open("xb") as dst:
                for block in iter(lambda:src.read(1024**2),b""):
                    dst.write(block)
            if digest(stage)!=checksum:
                raise ValueError("Restore verification failed")
            os.link(stage,path)
            stage.unlink()
    if path.stat().st_nlink!=1 or digest(path)!=checksum:
        raise ValueError("Shared or changed inspection copy")
    return checksum


def inspect(exp, name, core, action="check"):
    if action not in ("check","release","restore"):
        raise ValueError("Invalid inspection action")
    if action!="check":
        require_idle(exp)
    home = trial_folder(exp,name)
    read = lambda file: json.loads((home/file).read_bytes())
    workload = read("result.json")["workload"]
    if name == PROTECTED or workload not in CACHE_WORKLOADS:
        raise ValueError("Protected or ineligible trial")
    archive, metadata = archive_for(exp,home,core)
    probe = read("geography_serving_probe.json")
    alias = exp/"serving_checks"/name
    path = alias/"gold/streaming/provisional.duckdb"
    if (probe.get("inspection_alias_relative_to_experiment")!=alias.relative_to(exp).as_posix()
            or not probe["source_copy_verified"] or path.resolve()!=path or path.is_symlink()
            or not path.parent.is_dir()):
        raise ValueError("Unexpected inspection path")
    with ZipFile(archive) as bundle:
        if bundle.namelist().count("ui/dashboard_current.json")!=1:
            raise ValueError("Missing or ambiguous snapshot pointer")
        pointer = json.loads(bundle.read("ui/dashboard_current.json"))
    if pointer["run_id"]!=name or not re.fullmatch("dashboard_snapshots/[a-zA-Z0-9_-]+",pointer["path"]):
        raise ValueError("Unexpected archived generation")
    member = "ui/"+pointer["path"]+"/gold/streaming/provisional.duckdb"
    checksum = transfer(archive,member,path,action=="restore")
    recorded = probe.get("verified_files",{}).get("gold/streaming/provisional.duckdb")
    if (recorded is not None or workload.startswith("W3-")) and recorded!=checksum:
        raise ValueError("Streaming inspection digest differs from serving check")
    result = dict(trial=name,archive_sha256=metadata["sha256"],member=member,
                  sha256=checksum,allocated=allocated_bytes(path),status="verified")
    if action=="release":
        record = native_path(home/("inspection_release_"+uuid4().hex+".json"))
        atomic_json(record,result)
        require_idle(exp)
        if (core_fingerprint()!=core or path.resolve()!=path or path.stat().st_nlink!=1
                or digest(path)!=checksum or digest(archive)!=metadata["sha256"]):
            raise ValueError("Evidence changed after verification")
        path.unlink()
        result["status"]="released"
        atomic_json(record,result)
    return result


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment")
    parser.add_argument("trial")
    parser.add_argument("--action",choices=("check","restore","release"),default="check")
    args=parser.parse_args()
    print(json.dumps(inspect(current(args.experiment).resolve(),args.trial,core_fingerprint(),args.action)))
