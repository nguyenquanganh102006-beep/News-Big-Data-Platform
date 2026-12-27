"""Phase 4 container entry point. Only launch through phase4.launch."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
from time import perf_counter
from uuid import uuid4

from .model import digest,encode,open_adapter
from .reference import tape
from .workloads import execute,matrix,require

HERE = Path(__file__).resolve().parent


def config_hash():
    import subprocess,sys
    version = subprocess.check_output([sys.executable,"-c","from a2.processing import version;print(version())"],text=True).strip()
    from hashlib import sha256
    files = ("run_benchmark.py","reference.py","workloads.py","model.py","sql.py","mongo.py",
             "docker-compose.yml","Dockerfile","requirements.txt","resource_monitor.py","launch.py")
    return digest([version,[(f,sha256((HERE/f).read_bytes()).hexdigest()) for f in files]])


def load_results(folder):
    return [json.loads(path.read_bytes()) for path in folder.glob("*.json")]


def save(folder,row):
    name = "_".join(str(row[k]) for k in ("database","dataset","workload","scenario","concurrency","repetition"))
    target = folder/(name+"_"+uuid4().hex+".json")
    tmp = target.with_suffix(".partial")
    tmp.write_text(encode(row)+"\n")
    tmp.rename(target)
    print(name,row["status"],row.get("elapsed_s"),flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode",choices=["init","correctness","smoke","pilot","official","resume"])
    parser.add_argument("database",choices=["duckdb","postgres","mongodb"])
    parser.add_argument("--session",default="gold1")
    args = parser.parse_args()
    if not re.fullmatch("[a-zA-Z0-9_-]{1,48}",args.session):
        parser.error("invalid session")
    engine = args.database
    env = os.environ
    require(env["PHASE4_DB"]==engine,"unexpected database")
    mode = "official" if args.mode=="resume" else args.mode
    official = mode=="official"
    hw = json.loads(env["PHASE4_HARDWARE"])
    require(not hw["phase3_active"],"Phase 3 still active")
    if official:
        require(env["PHASE4_ISOLATION"]=="OFFICIAL_ISOLATED" and hw["phase3_verified"]==265,"not isolated")
    if mode=="init":
        db = open_adapter(engine,"p4_init")
        try:
            db.initialize()
            print(engine,db.version)
        finally:
            db.close()
        return
    session = Path("/results")/args.session
    folder = session/mode
    folder.mkdir(parents=True,exist_ok=True)
    code = config_hash()
    machine = {k:hw[k] for k in ("host_cpu","host_ram","engine_cpu","engine_ram","host","cgroup") if k in hw}
    budget = env["PHASE4_CPU"]+"cpu-"+env["PHASE4_RAM_BYTES"]+"bytes"
    if official:
        trials = load_results(session/"pilot")
        for family,scenario,n in matrix("pilot","pilot"):
            require(any(t["database"]==engine and t["config_hash"]==code and t["status"]=="passed"
                        and (t["workload"],t["scenario"],t["concurrency"],t["repetition"])==(family,scenario,n,1)
                        for t in trials),"run the separate pilot first")
    existing = load_results(folder)
    for row in existing:
        require(row["config_hash"]==code and row["hardware"]==machine and row["resource_config"]==budget,
                "environment drift, use a new session")
    if official and args.mode!="resume" and any(r["database"]==engine for r in existing):
        parser.error("existing results, use resume or another session")
    for size in (("S","M","L") if official else ("pilot",) if mode=="pilot" else ("smoke",)):
        start = perf_counter()
        data,checksum = tape(size)
        preparation = perf_counter()-start
        for r in existing:
            if r["dataset"]==size:
                require(r["dataset_hash"]==checksum,"reference changed")
        for family,scenario,n in matrix(mode,size):
            reps = [1] if family=="D0" else range(4) if official else [0,1]
            for rep in reps:
                identity = dict(database=engine,dataset=size,workload=family,scenario=scenario,concurrency=n,repetition=rep)
                if any(t["status"]=="passed" and all(t[k]==v for k,v in identity.items()) for t in existing):
                    continue
                row = dict(**identity,session=args.session,mode=mode,config_hash=code,dataset_hash=checksum,hardware=machine,
                           isolation=env["PHASE4_ISOLATION"],git_commit=env["GIT_COMMIT"],resource_config=budget,
                           timestamp=datetime.now(timezone.utc).isoformat(),profile=data["profile"],
                           cache="uncontrolled-first" if rep==0 or family=="D0" else "warm",
                           preparation_s=preparation,metrics={},status="failed",correctness=False,error_count=1)
                name = "p4_"+digest([args.session,mode,engine,size,family,scenario,n])[:20]
                start = perf_counter()
                try:
                    stats,version = execute(engine,name,data,family,scenario,n)
                    row.update(status="passed",correctness=True,error_count=0,metrics=stats,database_version=version)
                except Exception as exc:
                    row["error_type"] = type(exc).__name__
                    raise
                finally:
                    row["elapsed_s"] = perf_counter()-start
                    save(folder,row)
        del data


if __name__=="__main__":
    main()
