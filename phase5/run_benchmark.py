"""Container entrypoint. Immutable attempts, pilot selection and correctness gates."""
import argparse
import asyncio
from datetime import datetime, timezone
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
import re
from time import perf_counter
from uuid import uuid4

from .delivery import adapter, fixture, Ledger
from .plans import BROKERS, digest, suite, tuning
from .prepare import verify
from .workloads import execute

HERE = Path(__file__).parent


def save(path, value):
    path.parent.mkdir(parents=True,exist_ok=True)
    temp = path.with_suffix("."+uuid4().hex+".tmp")
    with temp.open("x",encoding="utf8") as stream:
        json.dump(value,stream,ensure_ascii=False,sort_keys=True,allow_nan=False,indent=2)
    if path.exists():
        raise FileExistsError(path)
    temp.rename(path)


def load_rows(directory):
    return sorted((json.loads(p.read_bytes()) for p in directory.glob("*.json")),
                  key=lambda row:row["timestamp"])


def select(pilots):
    # Relative utility, per broker and durability policy only.
    scores = []
    for cpu,rows in pilots.items():
        profile = {row["job"]["case"]:row for row in rows}
        if set(profile)!={"equivalence","stress","capacity","trace"} or not all(
                r["passed"] for r in profile.values()):
            continue
        stress = profile["stress"]["metrics"]
        cap = profile["capacity"]["metrics"]
        trace = profile["trace"]["metrics"]
        scores.append(dict(cpu=cpu,capacity=cap["acked_s"],stress=stress["acked_s"],
                           latency=max(stress["ack_ms"]["p99"],trace["ack_ms"]["p99"]),
                           cpu_cost=max(cap["cpu_per_1k"],1e-9),
                           ram=profile["capacity"]["resources"]["memory_peak_bytes"]))
    if not scores:
        raise ValueError("no valid pilot")
    for r in scores:
        r["score"] = sum(weight*(r[k]/max(x[k] for x in scores) if k in ("stress","capacity")
                                else min(x[k] for x in scores)/max(r[k],1e-9))
                         for k,weight in dict(capacity=.20,stress=.20,latency=.35,cpu_cost=.15,ram=.10).items())
    return max(scores,key=lambda x:x["score"])["cpu"],scores


def freeze(folder, signature, broker, profile):
    trials = {}
    for cpu in (2,4,6):
        rows = load_rows(folder/"pilot"/str(cpu))
        if len(rows)!=4:
            return
        if any(r["signature"]!=signature for r in rows):
            raise RuntimeError("mixed pilot environments")
        trials[cpu] = rows
    winner,scores = select(trials)
    config = tuning(broker,profile,winner)
    jobs = list(suite("official",config))
    sample = {r["job"]["case"]:r for r in trials[winner]}
    capacity = sample["capacity"]["metrics"]["acked_s"]
    estimate = sum(max(j.count/capacity,{"trace":sample["trace"]["metrics"]["seconds"],
                   "high":10,"burst":10,"stress":10,"pressure":30}.get(j.case,0))
                   for j in jobs)
    lock = dict(signature=signature,config=config,scores=scores,official_jobs=len(jobs),
                rough_transport_seconds=estimate, deployment=sample["trace"]["deployment"])
    save(folder/"lock.json",lock)
    print(json.dumps(lock))


def gate(folder, config, meta, mode):
    lock = json.loads((folder/"lock.json").read_bytes())
    if (lock["config"]!=config or lock["signature"]!=meta["signature"]
            or lock["deployment"]!=meta["deployment"]):
        raise ValueError("different environment or tuning from pilot")
    if mode=="official":
        rows = load_rows(folder/"correctness")
        if (len(rows)!=3 or {r["job"]["size"] for r in rows}!={"S","M","L"} or
                any(not r["passed"] or r["signature"]!=meta["signature"]
                    or r["config"]!=config or r["job"]["family"]!="Q0" for r in rows)):
            raise RuntimeError("S/M/L Q0 required")
        if meta["isolation"]!="OFFICIAL_ISOLATED":
            raise RuntimeError("official isolation missing")


def metadata(broker, sizes):
    env = os.environ
    if broker!=env["PHASE5_BROKER"] or not Path("/control").is_dir():
        raise RuntimeError("use guarded launcher")
    hardware = json.loads(env["PHASE5_HARDWARE"])
    if hardware["prior_active"] or not (hardware["phase3_complete"] and hardware["phase4_complete"]):
        raise RuntimeError("prior phases not verified")
    dep = json.loads(env["PHASE5_DEPLOYMENT"])
    if dep["cpu"]>8 or dep["broker_mib"]+dep["client_mib"]>5120:
        raise RuntimeError("quota violation")
    versions = {lib:version(lib) for lib in ("rstream","redis","confluent-kafka","kafka-python")}
    paths = [*HERE.glob("*.py"),*HERE.glob("adapters/*.py"),HERE/"docker-compose.yml",HERE/"Dockerfile"]
    code = {p.name:sha256(p.read_bytes()).hexdigest() for p in paths}
    hashes = {size:verify(size,Path("/fixtures"))["sha256"] for size in sizes}
    machine = {k:hardware[k] for k in ("host","host_cpu","host_ram","engine_cpu","engine_ram","cgroup")}
    signature = digest([machine,code,versions,hashes,dep["image_id"],dep["client_image_id"],env["PHASE5_PROFILE"]])
    return dict(hardware=hardware,deployment=dep,client_versions=versions,git=env["GIT_COMMIT"],
                broker_version=env["PHASE5_BROKER_VERSION"],isolation=env["PHASE5_ISOLATION"],
                startup_s=float(env["PHASE5_STARTUP_SECONDS"]),signature=signature,datasets=hashes)


async def run(args):
    broker = args.broker
    mode = "official" if args.mode=="resume" else args.mode
    if not re.fullmatch("[a-zA-Z0-9_-]{1,64}",args.session):
        raise ValueError("bad session")
    small = mode in ("init","smoke")
    meta = metadata(broker,["smoke"] if small else ["pilot","S","M","L"])
    profile = os.environ["PHASE5_PROFILE"]
    cpu = int(os.environ["PHASE5_BROKER_CPU"])
    config = tuning(broker,profile,2 if small else cpu)
    if small:
        config.update(broker_cpu=cpu,client_cpu=1)
    folder = Path("/results")/args.session/f"{broker}-{profile}"
    output = folder/mode
    if mode=="init":
        admin = adapter(dict(config,name="p5-"+uuid4().hex))
        try:
            await admin.create()
            await admin.delete()
        finally:
            await admin.close()
        print("Initialization OK")
        return
    if mode=="pilot":
        if (folder/"lock.json").exists():
            raise RuntimeError("pilot already frozen")
        output /= str(cpu)
    if mode in ("correctness","official"):
        gate(folder,config,meta,mode)
    rows = load_rows(output)
    if rows and mode=="official" and args.mode!="resume":
        raise RuntimeError("use resume")
    if any(r["signature"]!=meta["signature"] or r["deployment"]!=meta["deployment"] for r in rows):
        raise ValueError("incompatible history")
    jobs = list(suite(mode,config))
    print("planned",len(jobs),"existing",len(rows))
    for job in jobs:
        matches = [r for r in rows if r["job"]==job.data()]
        if matches:
            if not matches[-1]["passed"] and mode!="pilot":
                raise RuntimeError("failed evidence preserved, investigate before starting another session")
            continue
        actual = dict(config,name="p5-"+uuid4().hex)
        if job.case=="scale" or job.case=="parallel":
            actual["partitions"]=8
        started = perf_counter()
        book = Ledger(fixture(job,actual))
        row = dict(meta,spilled_bytes=book.data.spilled_bytes,config=config,active_config=actual,job=job.data(),passed=False,
                   timestamp=datetime.now(timezone.utc).isoformat(),prepare_s=perf_counter()-started,
                   dataset_sha256=meta["datasets"][job.size],mode=mode)
        try:
            async with asyncio.timeout(1800):
                row["metrics"] = await execute(actual,job,book)
            row["passed"] = True
        except Exception as error:
            row["failure"] = type(error).__name__
            row["metrics"] = book.status() | dict(confirmed=len(book.confirmed),
                unconfirmed=len(book.sent)-len(book.confirmed),timeouts=int(isinstance(error,TimeoutError)))
            if mode!="pilot":
                raise
        finally:
            book.data.close()
            row.update(resources=getattr(book,"resources",{}),wall_s=perf_counter()-started)
            save(output/f"{job.family}-{job.case}-{job.size}-{job.repeat}-{actual['name']}.json",row)
            print(job,row["passed"],row["wall_s"],flush=True)
    if mode=="pilot":
        freeze(folder,meta["signature"],broker,profile)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode",choices=("init","smoke","pilot","correctness","official","resume"))
    parser.add_argument("broker",choices=BROKERS)
    parser.add_argument("--session",required=True)
    asyncio.run(run(parser.parse_args()))
