import hashlib
import json
import os
from pathlib import Path
import re
from uuid import uuid4

BASE=Path("data_artifacts/phase6/bench")


def session(name):
    if not re.fullmatch("[A-Za-z0-9_-]{1,64}",name):
        raise ValueError("Invalid session")
    return BASE/name


def fingerprint(obj):
    return hashlib.sha256(json.dumps(obj,sort_keys=True,allow_nan=False).encode()).hexdigest()


def atomic(path,row):
    path.parent.mkdir(exist_ok=True,parents=True)
    tmp=path.with_suffix("."+uuid4().hex+".tmp")
    tmp.write_text(json.dumps(row,sort_keys=True,ensure_ascii=False,allow_nan=False,default=str),encoding="utf8")
    os.replace(tmp,path)


def lock(folder,settings,*,filename="lock.json"):
    path=folder/filename
    if path.exists():
        if json.loads(path.read_bytes())!=settings:
            raise ValueError("Session config changed. Keep previous evidence and use a fresh session.")
    else:
        atomic(path,settings)


def official_path(folder):
    """A host-only policy change keeps the original lock and raw checkpoints."""
    for name in ("official-part-log.json","official-no-reserve.json","official-lock.json","lock.json"):
        if (folder/name).is_file():
            return folder/name
    raise FileNotFoundError(folder/"lock.json")


def same_hardware(a,b):
    """Docker Desktop may report one 4 KiB page more or less after restart."""
    if a==b:
        return True
    if "docker_ram" not in a or "docker_ram" not in b:
        return False
    return (abs(a["docker_ram"]-b["docker_ram"])<=4096
            and dict(a,docker_ram=b["docker_ram"])==b)


def official_history(folder, original, *, filename="official-no-reserve.json", ledger="host-policy.json"):
    path=folder/filename
    if not path.is_file():
        return original, {}
    current=json.loads(path.read_bytes())
    history=json.loads((folder/ledger).read_bytes())
    if (history["before"]!=fingerprint(original) or history["after"]!=fingerprint(current)
            or not same_hardware(original["hardware"],current["hardware"])
            or original["approval"]!=current["approval"]
            or set(original["config"])!=set(current["config"])):
        raise ValueError("Incompatible host policy transition")
    for key,digest in history["checkpoints"].items():
        if not re.fullmatch(r"official-AN\d+-\d+-\d+",key) or fingerprint(
                json.loads((folder/key/"passed.json").read_bytes()))!=digest:
            raise ValueError("Original official checkpoint changed")
    return current,history["checkpoints"]


def done(folder,key):
    path=folder/key/"passed.json"
    if path.exists():
        r=json.loads(path.read_bytes())
        raw=folder/key/(r["run_id"]+".json")
        if (r["run_key"]!=key or r["status"]!="PASS" or
                not raw.is_file() or json.loads(raw.read_bytes())!=r):
            raise ValueError("Invalid checkpoint")
        return True
    # Recover a completed attempt after power loss between the two atomic renames.
    prior=[json.loads(p.read_bytes()) for p in (folder/key).glob("*.json")]
    passed=[r for r in prior if r.get("status")=="PASS" and r.get("run_key")==key]
    if len(passed)>1:
        raise ValueError("Ambiguous checkpoint")
    if passed:
        if json.loads((folder/key/(passed[0]["run_id"]+".json")).read_bytes())!=passed[0]:
            raise ValueError("Ambiguous raw evidence")
        atomic(path,passed[0])
        return True
    return False


def finish(folder,key,row):
    if done(folder,key):
        raise ValueError("Successful checkpoint is immutable")
    atomic(folder/key/(row["run_id"]+".json"),row)
    if row["status"]=="PASS":
        atomic(folder/key/"passed.json",row)


def require(folder,keys):
    missing=[k for k in keys if not done(folder,k)]
    if missing:
        raise RuntimeError("Required gate missing: "+", ".join(missing))
