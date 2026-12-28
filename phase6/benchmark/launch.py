"""Host guard. Never starts or stops any Phase 5 service."""
import argparse
from contextlib import contextmanager
from docker.errors import NotFound
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
from time import monotonic,sleep
from uuid import uuid4
import psutil

from phase6.guard import check
from phase6.inventory import checksum
from .resume import BASE,session,lock,done,require,atomic,fingerprint
from .monitor import stack_summary
from .workloads import ROOT,CONFIG,cells

PROJECT="a2phase6bench"
PHASE5=Path("data_artifacts/phase5_chain/progress.md")
DOCKER=ROOT/"docker"


def approval():
    return fingerprint({name:checksum(ROOT/name) for name in (
        "reports/matrix.csv","config/benchmark.yaml","config/scoring.yaml","config/engines.yaml")})


def guard(stage,marker=PHASE5):
    lines=marker.read_text(encoding="utf8").splitlines() if marker.exists() else []
    if len(lines)<3 or lines[2].strip()!="Completed":
        raise SystemExit("WAITING_FOR_EXECUTION: Phase 5 not completed")
    for p in psutil.process_iter(["cmdline"]):
        args=p.info.get("cmdline") or []
        if any(a in ("phase5.chain","phase5.launch","phase5.run_benchmark") for a in args):
            raise SystemExit("Phase 5 still active")
    check()
    if (psutil.virtual_memory().available<6*2**30 or
            shutil.disk_usage(".").free < CONFIG["estimate"]["disk_gib"]*2**30):
        raise SystemExit("WAITING_FOR_EXECUTION: insufficient host reserve")


def compose(engine,scope):
    cmd=["docker","compose","-p",PROJECT,"-f",str(DOCKER/"compose.yaml")]
    override=DOCKER/(engine+".yaml")
    if override.is_file():
        cmd+=["-f",str(override)]
    return cmd+["--profile","runner","--profile",engine+("-isolated" if scope=="isolated" else "")]


def services(engine,scope):
    names=["mongo"] if scope=="e2e" or engine in ("AN0","AN4") else []
    return names+{"AN3":["clickhouse"],"AN4":["trino"]}.get(engine,[])


def preflight(config,names):
    cpu=ram=0
    for name in [*names,"client"]:
        service=config["services"][name]
        cpu+=float(service["cpus"])
        ram+=int(service["mem_limit"])
        if int(service["memswap_limit"])!=int(service["mem_limit"]):
            raise ValueError("Swap must be disabled")
    if cpu>CONFIG["budget"]["cpu"] or ram>CONFIG["budget"]["ram_mib"]*2**20:
        raise ValueError("Stack exceeds budget")
    return cpu,ram


def settings(client,env):
    info=client.info()
    if client.containers.list():
        raise SystemExit("WAITING_FOR_EXECUTION: another container is running")
    if info["NCPU"]<8 or info["MemTotal"]<6*2**30:
        raise SystemExit("Docker resource reserve insufficient")
    result=dict(approval=approval(),git=subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip(),
        hardware=dict(host_cpu=psutil.cpu_count(),host_ram=psutil.virtual_memory().total,
                      docker_cpu=info["NCPU"],docker_ram=info["MemTotal"],version=info["ServerVersion"]),config={})
    paths=[p for p in ROOT.rglob("*") if p.is_file() and (p.suffix in
           (".py",".json",".yaml",".toml") or DOCKER in p.parents) and "tests" not in p.parts]
    paths.extend([Path("src/events/aggregation.py"),Path("src/config/geonames_admin1.json"),
                  Path("src/config/map_boundaries/manifest.json")])
    code=fingerprint({str(p):checksum(p) for p in paths})
    for engine in CONFIG["engines"]:
        profiles=[]
        for mode in ("isolated","e2e"):
            cfg=json.loads(subprocess.check_output([*compose(engine,mode),"config","--format","json"],env=env))
            names=services(engine,mode)
            budget=preflight(cfg,names)
            images={n:client.images.get(cfg["services"][n]["image"]).id for n in [*names,"client"]}
            profiles.append([budget,images])
        result["config"][engine]=fingerprint([code,profiles])
    return result


@contextmanager
def exclusive():
    BASE.mkdir(exist_ok=True,parents=True)
    with (BASE/"active.lock").open("a+b") as stream:
        stream.seek(0)
        if os.name=="nt":
            import msvcrt
            msvcrt.locking(stream.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


def stats(client):
    points={}
    for con in client.containers.list(filters={"label":"com.docker.compose.project="+PROJECT}):
        try:
            raw=con.stats(stream=False,one_shot=True)
            io=raw.get("blkio_stats",{}).get("io_service_bytes_recursive") or []
            cpu=raw["cpu_stats"]
            points[con.labels["com.docker.compose.service"]]=dict(
                cpu_s=cpu["cpu_usage"]["total_usage"]/1e9,rss=raw["memory_stats"].get("usage"),
                throttled=cpu.get("throttling_data",{}).get("throttled_time"),
                read=sum(v["value"] for v in io if v["op"].lower()=="read") if io else None,
                write=sum(v["value"] for v in io if v["op"].lower()=="write") if io else None)
        except (KeyError,RuntimeError,NotFound):
            continue
    return points


def attempt(client,env,folder,cell,rep):
    eng,mode=cell["engine"],cell["scope"]
    cmd=compose(eng,mode)
    names=services(eng,mode)
    key=cell["cell"]+"-"+str(rep)
    if client.volumes.list(filters={"label":"com.docker.compose.project="+PROJECT}):
        raise RuntimeError("Inspect pre-existing Phase 6 volumes before continuing")
    start=monotonic()
    samples=[]
    exit_code=None
    path=folder/key/("host-"+uuid4().hex+".log")
    path.parent.mkdir(parents=True,exist_ok=True)
    try:
        if names:
            subprocess.run([*cmd,"up","--wait","--wait-timeout","150","--pull","never",*names],
                           check=True,env=env)
        startup=monotonic()-start
        samples.append(dict(t=0,services=stats(client)))
        proc=subprocess.Popen([*cmd,"run","--rm","-T","--no-deps","--pull","never","client",
                    "--session",folder.name,"--stage",cell["stage"],"--engine",eng,
                    "--cell",cell["cell"],"--rep",str(rep)],env=env)
        try:
            while proc.poll() is None:
                if monotonic()-start>3600:
                    raise TimeoutError(key)
                if PHASE5.read_text(encoding="utf8").splitlines()[2]!="Completed":
                    raise RuntimeError("Phase 5 status changed")
                samples.append(dict(t=monotonic()-start-startup,services=stats(client)))
                sleep(1)
            exit_code=proc.returncode
            if proc.returncode or not done(folder,key):
                raise RuntimeError("Failed cell "+key)
        finally:
            if proc.poll() is None:
                proc.terminate()
    finally:
        atomic(path,dict(run_key=key,exit_code=exit_code,stack=stack_summary(samples),startup_s=locals().get("startup"),points=samples,
                         wall_s=monotonic()-start,done=done(folder,key)))
        subprocess.run([*cmd,"down","--volumes"],env=env,check=True)


def main():
    p=argparse.ArgumentParser()
    p.add_argument("--session",required=True)
    p.add_argument("--stage",choices=["prepare",*CONFIG["rounds"]],required=True)
    p.add_argument("--engine",choices=CONFIG["engines"])
    p.add_argument("--approved",help="SHA-256 reviewed by project owner")
    args=p.parse_args()
    official=args.stage in ("official","stress")
    if official and args.approved!=approval():
        raise SystemExit("WAITING_FOR_EXECUTION: matrix and weights need owner approval")
    guard(args.stage)
    import docker
    from contextlib import closing
    folder=session(args.session)
    env=dict(os.environ,PHASE6_CH_PASSWORD=secrets.token_hex(24))
    with exclusive(),closing(docker.from_env(timeout=15)) as client:
        if client.containers.list(all=True,filters={"label":"com.docker.compose.project="+PROJECT}):
            raise SystemExit("Inspect unclean previous benchmark project before resuming")
        if args.stage=="prepare":
            if client.containers.list() or (folder/"lock.json").exists():
                raise SystemExit("Do not rebuild images in an active or locked session")
            cmd=compose("AN0","e2e")
            subprocess.run([*cmd,"build","client"],env=env,check=True)
            for eng,name in (("AN0","mongo"),("AN3","clickhouse"),("AN4","trino")):
                guard(args.stage)
                subprocess.run([*compose(eng,"e2e"),"pull",name],env=env,check=True)
            return
        config=settings(client,env)
        path=folder/"lock.json"
        if path.exists():
            config["git"]=json.loads(path.read_bytes())["git"]
        lock(folder,config)
        if official:
            for candidate in CONFIG["engines"]:
                require(folder,[f"correctness-{candidate}-00-1",f"pilot-{candidate}-00-1"])
        for eng in ([args.engine] if args.engine else CONFIG["engines"]):
            if args.stage!="correctness":
                require(folder,[f"correctness-{eng}-00-1"])
            if official:
                require(folder,[f"pilot-{eng}-00-1"])
            for cell in cells(args.stage,eng):
                for rep in range(1-cell["warmups"],cell["repetitions"]+1):
                    key=cell["cell"]+"-"+str(rep)
                    if done(folder,key):
                        continue
                    guard(args.stage)
                    live=settings(client,env)
                    atomic(folder/"current.json",dict(git=live["git"]))
                    if any(config[k]!=live[k] for k in config if k!="git"):
                        raise RuntimeError("Locked environment changed")
                    if official:
                        atomic(folder/"approved.json",dict(approval=args.approved))
                    atomic(folder/"progress.json",dict(state="BENCHMARK_RUNNING",key=key))
                    try:
                        attempt(client,env,folder,cell,rep)
                    except BaseException:
                        atomic(folder/"progress.json",dict(state="INTERRUPTED",key=key))
                        raise
        atomic(folder/"progress.json",dict(state="STAGE_FINISHED",stage=args.stage,engine=args.engine))


if __name__=="__main__":
    main()
