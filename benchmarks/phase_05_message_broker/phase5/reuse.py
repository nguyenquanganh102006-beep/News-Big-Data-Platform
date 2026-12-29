"""Carry forward unchanged profiles into a fresh session without editing source evidence."""
import argparse
import json
import re
import shutil
import tempfile
from pathlib import Path

from .plans import PROFILES, suite, tuning
from .scope import scope, signature

ROOT = Path(__file__).resolve().parent / "results"
PROFILES_BY_NAME = {f"{b}-{p}":(b,p) for b,ps in PROFILES.items() for p in ps}


def session(name):
    if not re.fullmatch("[a-zA-Z0-9_-]{1,64}", name):
        raise ValueError("Invalid session")
    return ROOT/name


def compatible(row, broker, profile, code):
    cfg = row["config"]
    return (cfg["broker"] == broker and cfg["profile"] == profile and row.get("scope")==code
            and row["signature"] == signature(row["hardware"],code,row["client_versions"],
                row["datasets"],row["deployment"],profile))


def ready(folder):
    broker,profile = PROFILES_BY_NAME[folder.name]
    code = scope(broker)
    lock = json.loads((folder/"lock.json").read_bytes())
    config = lock["config"]
    if config != tuning(broker,profile,config["broker_cpu"]):
        raise ValueError("Invalid pilot configuration")
    rows = [json.loads(f.read_bytes()) for f in (folder/"correctness").glob("*.json")]
    if not all(compatible(r,broker,profile,code) and r["signature"]==lock["signature"]
               and r["deployment"]==lock["deployment"] and r["config"]==config
               and r["passed"] is True for r in rows):
        raise ValueError("Incompatible Q0 evidence. Use a fresh session with --carry.")
    return sorted((r["job"] for r in rows), key=lambda j:j["size"]) == sorted(
        (job.data() for job in suite("correctness",config)),key=lambda j:j["size"])


def carry(source, target):
    if not source.is_dir() or target.exists():
        raise ValueError("Expected existing source and unused destination")
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        staged = Path(tmp)/target.name
        staged.mkdir()
        for name,(broker,profile) in PROFILES_BY_NAME.items():
            folder = source/name
            if not folder.is_dir():
                continue
            code = scope(broker)
            files = [p for p in folder.rglob("*.json") if p.name!="lock.json"]
            if not files or not all(compatible(json.loads(p.read_bytes()),broker,profile,code)
                                    for p in files):
                print("Re-measure changed profile",name)
                continue
            # Preserve the entire profile, including failures and incomplete pilots.
            shutil.copytree(folder,staged/name)
            print("Carried",name,len(files))
        (staged/"origin.txt").write_text(source.name,encoding="utf8")
        staged.rename(target)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--carry",nargs=2,metavar=("FROM","TO"))
    action.add_argument("--ready",nargs=2,metavar=("SESSION","PROFILE"))
    args = parser.parse_args()
    if args.carry:
        carry(*map(session,args.carry))
    else:
        name,label = args.ready
        if label not in PROFILES_BY_NAME:
            parser.error("Invalid broker profile")
        if not ready(session(name)/label):
            raise SystemExit(3)
        print("Verified existing Q0 S/M/L", label)
