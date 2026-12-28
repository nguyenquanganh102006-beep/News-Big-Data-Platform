"""Host guard. Never starts or stops any Phase 5 service."""
import argparse
from hashlib import sha256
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
from .resume import BASE,session,lock,done,require,atomic,fingerprint,same_hardware
from .monitor import stack_summary
from .workloads import ROOT,CONFIG,cells,pilot_keys

PROJECT="a2phase6bench"
PHASE5=Path("data_artifacts/phase5_chain/progress.md")
DOCKER=ROOT/"docker"


def approval():
    # A Git checkout may convert text to CRLF on Windows.
    return fingerprint({name:sha256((ROOT/name).read_bytes().replace(b"\r\n",b"\n")).hexdigest() for name in (
        "reports/matrix_v3.csv","config/benchmark.yaml","config/scoring.yaml","config/engines.yaml")})


def guard(stage,marker=PHASE5):
    lines=marker.read_text(encoding="utf8").splitlines() if marker.exists() else []
    if len(lines)<3 or lines[2].strip()!="Completed":
        raise SystemExit("WAITING_FOR_EXECUTION: Phase 5 not completed")
    for p in psutil.process_iter(["cmdline"]):
        args=p.info.get("cmdline") or []
        if any(a in ("phase5.chain","phase5.launch","phase5.run_benchmark") for a in args):
            raise SystemExit("Phase 5 still active")
    check(benchmark=stage in CONFIG["rounds"])
    free=shutil.disk_usage(".").free/2**30
    if free<CONFIG["estimate"]["disk_gib"]:
        raise SystemExit(f"WAITING_FOR_EXECUTION: disk free {free:.1f} GiB < {CONFIG['estimate']['disk_gib']} GiB")


def compose(engine,scope):
    cmd=["docker","compose","-p",PROJECT,"-f",str(DOCKER/"compose.yaml")]
    override=DOCKER/(engine+".yaml")
    if override.is_file():
        cmd+=["-f",str(override)]
    extra=DOCKER/(engine+"-isolated.yaml")
    if scope=="isolated" and extra.is_file():
        cmd+=["-f",str(extra)]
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
    if str(info.get("CgroupVersion"))!="2":
        raise SystemExit("cgroup v2 required for stack pressure counters")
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
    """Read counters in parallel to minimize skew between containers."""
    from concurrent.futures import ThreadPoolExecutor
    def point(con):
        try:
            raw=con.stats(stream=False,one_shot=True)
            io=raw.get("blkio_stats",{}).get("io_service_bytes_recursive")
            cpu=raw["cpu_stats"]
            net=raw.get("networks")
            mem=raw["memory_stats"]
            return con.labels["com.docker.compose.service"],dict(
                cpu_s=cpu["cpu_usage"]["total_usage"]/1e9,rss=mem.get("usage"),
                throttled=cpu.get("throttling_data",{}).get("throttled_time"),
                read=sum(v["value"] for v in io if v["op"].lower()=="read") if io is not None else None,
                write=sum(v["value"] for v in io if v["op"].lower()=="write") if io is not None else None,
                rx=sum(v["rx_bytes"] for v in net.values()) if net else None,
                tx=sum(v["tx_bytes"] for v in net.values()) if net else None,
                swap=mem.get("stats",{}).get("swap"),
                oom_killed=con.attrs["State"].get("OOMKilled"))
        except (KeyError,RuntimeError,NotFound):
            return None
    containers=client.containers.list(filters={"label":"com.docker.compose.project="+PROJECT})
    with ThreadPoolExecutor(max_workers=3) as pool:
        return dict(item for item in pool.map(point,containers) if item)


def pressure(client):
    """One out-of-band check after the idle window, before releasing the client."""
    result={}
    for container in client.containers.list(filters={"label":"com.docker.compose.project="+PROJECT}):
        name=container.labels["com.docker.compose.service"]
        def read(path):
            code,out=container.exec_run(["cat","/sys/fs/cgroup/"+path])
            return out.decode().strip() if code==0 else None
        events=read("memory.events")
        swap=read("memory.swap.current")
        high=read("memory.swap.peak")
        if not events or swap is None:
            raise RuntimeError("cgroup v2 memory telemetry unavailable for "+name)
        values={k:int(n) for k,n in (line.split() for line in events.splitlines())}
        result[name]=dict(oom=values["oom"],oom_kill=values["oom_kill"],
                          swap_bytes=int(swap),swap_peak_bytes=int(high) if high is not None else None)
    return result


class HostMeter:
    """Fresh handshake per run. Never acknowledge a partial or reset counter."""
    def __init__(self, folder, names, startup, client):
        self.folder=folder
        self.names=[*names,"client"]
        self.startup=startup
        self.client=client
        self.points=[]
        self.origin=monotonic()
        self.run_id=None
        self.existing=set(folder.glob("*.start"))
        self.windows={}
        self.next_sample=0

    def sample(self):
        begin=monotonic()
        values=stats(self.client)
        self.points.append(dict(t=(begin+monotonic())/2-self.origin,services=values,
                                collection_s=monotonic()-begin))
        self.next_sample=monotonic()+.25

    def poll(self):
        if self.windows:
            return
        starts=set(self.folder.glob("*.start"))-self.existing
        if not starts:
            if monotonic()>=self.next_sample:
                self.sample()
            return
        if len(starts)!=1:
            raise ValueError("Ambiguous runner")
        signal=starts.pop()
        if self.run_id:
            signal=signal.with_suffix(".stop")
            if not signal.exists():
                if monotonic()>=self.next_sample:
                    self.sample()
                return
        if signal.stem!=json.loads(signal.read_bytes())["run_id"]:
            raise ValueError("Invalid meter signal")
        self.sample()
        if set(self.points[-1]["services"])!=set(self.names):
            raise RuntimeError("Incomplete service sample")
        if not self.run_id:
            self.run_id=signal.stem
            self.begin=len(self.points)-1
        else:
            end=len(self.points)-1
            measured=stack_summary(self.points[self.begin:end+1],self.names)
            if (measured["cpu_seconds"] is None or measured["missing_samples"] or
                    any(s["oom_killed"] or s["peak_swap_bytes"] for s in measured["services"].values())):
                raise RuntimeError("Missing or invalid stack measurements")
            # Observe residual work with the client held idle. Not a full compaction cycle.
            sleep(1)
            self.sample()
            measured["pressure"]=pressure(self.client)
            if set(measured["pressure"])!=set(self.names) or any(
                    any(v.values()) for v in measured["pressure"].values()):
                raise RuntimeError("OOM, swap usage or incomplete cgroup telemetry")
            self.windows=dict(preparation=stack_summary(self.points[:self.begin+1],self.names),
                              measured=measured,background=stack_summary(self.points[end:],self.names))
        atomic(signal.with_suffix(signal.suffix+".ack"),
               dict(run_id=self.run_id,startup_s=self.startup,**self.windows))


def attempt(client,env,folder,cell,rep):
    eng,mode=cell["engine"],cell["scope"]
    cmd=compose(eng,mode)
    names=services(eng,mode)
    key=cell["cell"]+"-"+str(rep)
    if client.volumes.list(filters={"label":"com.docker.compose.project="+PROJECT}):
        raise RuntimeError("Inspect pre-existing Phase 6 volumes before continuing")
    start=monotonic()
    meter=None
    exit_code=None
    path=folder/key/("host-"+uuid4().hex+".log")
    path.parent.mkdir(parents=True,exist_ok=True)
    try:
        if names:
            subprocess.run([*cmd,"up","--wait","--wait-timeout","150","--pull","never",*names],
                           check=True,env=env)
        startup=monotonic()-start
        meter=HostMeter(path.parent,names,startup,client)
        meter.sample()
        proc=subprocess.Popen([*cmd,"run","--rm","-T","--no-deps","--pull","never","client",
                    "--session",folder.name,"--stage",cell["stage"],"--engine",eng,
                    "--cell",cell["cell"],"--rep",str(rep)],env=env)
        try:
            while proc.poll() is None:
                if monotonic()-start>3600:
                    raise TimeoutError(key)
                if PHASE5.read_text(encoding="utf8").splitlines()[2]!="Completed":
                    raise RuntimeError("Phase 5 status changed")
                meter.poll()
                sleep(.025)
            exit_code=proc.returncode
            if proc.returncode or not meter.windows or not done(folder,key):
                raise RuntimeError("Failed cell "+key)
        finally:
            if proc.poll() is None:
                proc.terminate()
    finally:
        samples=meter.points if meter else []
        atomic(path,dict(run_key=key,exit_code=exit_code,stack=stack_summary(samples,[*names,"client"]),
                         run_id=meter.run_id if meter else None,startup_s=locals().get("startup"),points=samples,
                         **(meter.windows if meter else {}),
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
    if official:
        from .pilot import evidence,reduced_scope
        if not args.approved or args.approved!=evidence(session(args.session))[0]:
            raise SystemExit("WAITING_FOR_EXECUTION: matrix, scoring and pilot need owner approval")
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
            for eng,name in (("AN0","mongo"),("AN3","clickhouse")):
                guard(args.stage)
                subprocess.run([*compose(eng,"e2e"),"pull",name],env=env,check=True)
            return
        from phase6.datasets import manifest
        from phase6.datasets.validator import fingerprint as dataset_hash
        for size in (("S","M","L","XL") if args.stage=="stress" else ("S","M","L")):
            meta=manifest(size)
            if dataset_hash(meta)!=meta["checksum"] or (size!="S" and
                  (meta["generator_version"]!=3 or meta["scale_axis"]!="e2e")):
                raise ValueError("Dataset lock mismatch "+size)
        config=settings(client,env)
        path=folder/"lock.json"
        if official:
            original=json.loads(path.read_bytes())
            if reduced_scope(original,config["approval"]):
                if not same_hardware(config["hardware"],original["hardware"]):
                    raise ValueError("Hardware changed since pilot")
                path=folder/"official-lock.json"
            if (folder/"official-no-reserve.json").exists():
                from .resume import official_history,official_path
                prior,_=official_history(folder,json.loads(path.read_bytes()))
                official_history(folder,prior,filename="official-part-log.json",ledger="part-log-policy.json")
                path=official_path(folder)
        if path.exists():
            prior=json.loads(path.read_bytes())
            config["git"]=prior["git"]
            if official and same_hardware(config["hardware"],prior["hardware"]):
                config["hardware"]=prior["hardware"]
        lock(folder,config,filename=path.name)
        if args.stage!="correctness":
            require(folder,[f"correctness-{eng}-00-1" for eng in CONFIG["engines"]])
        if official:
            for candidate in CONFIG["engines"]:
                require(folder,[f"correctness-{candidate}-00-1",*pilot_keys(candidate)])
        for eng in ([args.engine] if args.engine else CONFIG["engines"]):
            if args.stage!="correctness":
                require(folder,[f"correctness-{eng}-00-1"])
            if official:
                require(folder,pilot_keys(eng))
            for cell in cells(args.stage,eng):
                for rep in range(1,cell["repetitions"]+1):
                    key=cell["cell"]+"-"+str(rep)
                    if done(folder,key):
                        continue
                    guard(args.stage)
                    live=settings(client,env)
                    atomic(folder/"current.json",dict(git=live["git"],hardware=live["hardware"]))
                    if official and same_hardware(config["hardware"],live["hardware"]):
                        live["hardware"]=config["hardware"]
                    if any(config[k]!=live[k] for k in config if k!="git"):
                        raise RuntimeError("Locked environment changed")
                    if official:
                        atomic(folder/"approved.json",dict(approval=config["approval"],pilot=args.approved))
                    atomic(folder/"progress.json",dict(state="BENCHMARK_RUNNING",key=key))
                    try:
                        attempt(client,env,folder,cell,rep)
                    except BaseException:
                        atomic(folder/"progress.json",dict(state="INTERRUPTED",key=key))
                        raise
        atomic(folder/"progress.json",dict(state="STAGE_FINISHED",stage=args.stage,engine=args.engine))


if __name__=="__main__":
    main()
