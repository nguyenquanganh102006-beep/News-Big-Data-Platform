"""Host-side Docker guard and broker supervisor. Run via python -m phase5.launch.

check, prepare --size all, build, cleanup [--volumes]
init|smoke|pilot|correctness|official|resume BROKER --profile durable --broker-cpu 4 --session msg1

Only check and project-specific cleanup are available before verified Phase 3/4.
Use the 2/4/6 CPU splits for pilots and the winning split for correctness and
official/resume. Init and smoke use a fixed 1+1 CPU split. The runner validates
pilot locks and Q0, and receives mode, broker and the other runner arguments.
No Docker socket is mounted in the client. Only a fixed storage query and
SIGKILL/restart of this invocation's one verified broker are exposed to it.
"""
import argparse
from contextlib import ExitStack,closing
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

import docker
import psutil

from phase4 import chain, launch as previous
from .plans import BROKERS, PROFILES
from .scope import scope

ROOT = Path(__file__).resolve().parents[1]
HERE = ROOT/"phase5"
DATA = ROOT/"data_artifacts"
PROJECT = "a2phase5broker"
COMPOSE = ["docker","compose","--project-name",PROJECT,"--file",str(HERE/"docker-compose.yml")]
PATHS = dict(kafka="/var/lib/kafka/data",redpanda="/var/lib/redpanda/data",
             redis="/data",rabbitmq="/var/lib/rabbitmq")
SMALL = ("init","smoke")
GIB = 1024**3


def _busy(containers):
    if previous._phase3(containers) or any(c["project"]==previous.PROJECT for c in containers):
        return True
    for p in psutil.process_iter(["name","cmdline"]):
        name = (p.info["name"] or "").lower()
        if not name.startswith(("python","powershell","pwsh","py.exe")):
            continue
        args = [arg.replace("\\","/").lower() for arg in (p.info["cmdline"] or [])]
        if any(a.startswith(("phase4.","phase3.")) or
               a.endswith(("phase3/v2/a2/measure.ps1","phase4/chain.py","phase4/launch.py"))
               for a in args):
            return True
    return False


def inspect(client):
    hw = previous.inspect(client)
    hw["prior_active"] = _busy(hw["containers"])
    hw["phase3_complete"] = chain.valid_checks(chain.P3/"reports/checks.csv")
    records = [json.loads(path.read_bytes()) for path in (chain.RESULTS/"official").glob("*.json")]
    hw.update(phase4_count=len(records),phase4_complete=chain.finished(records))
    return hw


def blockers(hw,small):
    reasons = previous.blockers(hw,small,small_mib=2048)
    if any(c["project"]==PROJECT for c in hw["containers"]):
        reasons.append("Phase 5 container already active")
    if hw["prior_active"]:
        reasons.append("A Phase 3 or 4 process is running")
    if not hw["phase3_complete"] or not hw["phase4_complete"]:
        reasons.append("Both Phase 3 and Phase 4 must have complete verified results")
    if hw["disk_free"] < shutil.disk_usage(ROOT).total*.1:
        reasons.append("Reserve at least ten percent of the disk")
    return reasons


def resources(args):
    small = args.mode in SMALL
    cpu = 2 if small else 8
    broker = 1 if small else args.broker_cpu
    return dict(cpu=cpu,broker_cpu=broker,client_cpu=cpu-broker,
                broker_mib=1280 if small else 3072,client_mib=768 if small else 2048)


def environment(args,hw,control):
    r = resources(args)
    durable = args.profile=="durable"
    compact = args.mode in SMALL
    env = dict(os.environ, GIT_COMMIT=previous._read("git","rev-parse","HEAD"),
               P5_RUN=uuid.uuid4().hex,P5_CONTROL=control.as_posix(),
               PHASE5_SCOPE=scope(args.broker), PHASE5_PROFILE=args.profile,PHASE5_BROKER=args.broker,
               PHASE5_CPU=str(r["cpu"]),PHASE5_BROKER_CPU=str(r["broker_cpu"]),
               PHASE5_CLIENT_CPU=str(r["client_cpu"]),
               P5_BROKER_MIB=str(r["broker_mib"]),P5_CLIENT_MIB=str(r["client_mib"]),
               PHASE5_RAM_BYTES=str((r["broker_mib"]+r["client_mib"])*1024**2),
               PHASE5_HARDWARE=json.dumps(hw,separators=(",",":")),
               PHASE5_ISOLATION="OFFICIAL_ISOLATED" if args.mode in ("official","resume")
                                else "PRELIMINARY_NON_ISOLATED",
               P5_REDIS_FSYNC="always" if durable else "everysec",
               P5_REDIS_MIB="700" if compact else "1900",
               P5_HEAP_MIB="512" if compact else "1280",
               P5_RP_MIB="960" if compact else "2400",
               P5_FLUSH="1" if durable else str(2**63-1))
    if args.broker=="rabbitmq":
        password = DATA/".phase5-rabbit-secret"
        if not password.exists():
            with password.open("x") as file:
                file.write(secrets.token_hex(24))
        env.update(PHASE5_RABBIT_USER="phase5",PHASE5_RABBIT_PASSWORD=password.read_text().strip())
    return env


def _broker(client,env,identity=None):
    broker = env["PHASE5_BROKER"]
    name = f"{PROJECT}-{broker}-1"
    candidate = client.containers.get(identity or name)
    labels = candidate.labels
    if (candidate.name!=name or labels.get("com.docker.compose.project")!=PROJECT or
            labels.get("com.docker.compose.service")!=broker or labels.get("phase5.run")!=env["P5_RUN"] or
            (identity and candidate.id!=identity)):
        raise RuntimeError("Unsafe broker identity")
    return candidate


def _storage_bytes(client, env, identity, guard):
    """Retry the same block count when files disappear during a directory walk."""
    path = PATHS[env["PHASE5_BROKER"]]
    delays = (0, .1, .2, .4, .8, 1.6)
    for attempt, delay in enumerate(delays, 1):
        if delay:
            time.sleep(delay)
        guard()
        broker = _broker(client, env, identity)
        if broker.status != "running":
            raise RuntimeError("Broker is not running")
        code, streams = broker.exec_run(["du", "-sk", path], demux=True)
        out, err = streams or (None, None)
        match = re.fullmatch(rb"([0-9]+)[ \t]+" + re.escape(path.encode()) + rb"\r?\n?", out or b"")
        if code == 0 and match and not err:
            return int(match[1]) * 1024
        # A partial total can accompany an error. Never count it or substitute zero.
        reason = (err or out or b"no output")[:300].decode("utf8", "replace")
        print(f"storage {env['PHASE5_BROKER']} du attempt {attempt}/{len(delays)} "
              f"exit={code} diagnostic={reason!a}", flush=True)
        if code in (126, 127) or b"Permission denied" in (err or b""):
            break
    raise RuntimeError(f"Cannot measure persistent storage for {path} after {attempt} attempts")


def _handle(client,env,identity,request,mode,guard):
    if not re.fullmatch("[a-f0-9]{32}\\.request",request.name) or request.is_symlink():
        raise RuntimeError("Bad control file")
    action = request.read_text()
    if action=="storage":
        value = _storage_bytes(client,env,identity,guard)
    elif action=="restart" and mode in ("official","resume"):
        original = _broker(client,env,identity)
        if original.status!="running":
            raise RuntimeError("Broker is not running")
        guard()
        start = time.monotonic()
        original.kill(signal="SIGKILL")
        original.wait(timeout=10)
        original = _broker(client,env,identity)
        original.start()
        while time.monotonic()-start<120:
            guard()
            original.reload()
            if original.attrs["State"]["Health"]["Status"]=="healthy":
                break
            time.sleep(.25)
        else:
            raise TimeoutError("Broker restart did not restore readiness")
        value = time.monotonic()-start
    else:
        raise ValueError("Unsupported Phase 5 broker request")
    tmp = request.with_suffix(".tmp")
    tmp.write_text(json.dumps(value))
    tmp.rename(request.with_suffix(".answer"))
    request.unlink()


def monitored(client,mode,command,env=None,identity=None):
    small = mode in SMALL
    last = previous._linux()
    stamp,io = time.monotonic(),previous._disk()
    psutil.cpu_percent()
    def guard():
        nonlocal stamp,io,last
        if time.monotonic()-stamp<2:
            return
        current = previous._linux()
        disk,now = previous._disk(),time.monotonic()
        usage = shutil.disk_usage(ROOT)
        if (_busy(previous._active(client)) or previous.swap_pressure(current,last)
                or current["available"]<(3*GIB if small else 256*1024**2)
                or psutil.virtual_memory().available<(3*GIB if small else 512*1024**2)
                or usage.free<max(10*GIB,usage.total*.1)
                or (small and (psutil.cpu_count()*(1-psutil.cpu_percent()/100)<2
                               or (disk-io)/(now-stamp)>100*1024**2))):
            raise previous.ResourcePressure(
                f"Phase 5 pressure host={psutil.virtual_memory().available/GIB:.2f}GiB "
                f"VM={current['available']/GIB:.2f}GiB swap_out={current['swap_out']-last['swap_out']} "
                f"disk={(disk-io)/(now-stamp)/1024**2:.1f}MiB/s")
        stamp,io,last = now,disk,current
    process = subprocess.Popen(command,cwd=ROOT,env=env)
    try:
        while process.poll() is None:
            guard()
            if identity:
                for request in Path(env["P5_CONTROL"]).glob("*.request"):
                    _handle(client,env,identity,request,mode,guard)
            try:
                process.wait(timeout=.1 if identity else 1)
            except subprocess.TimeoutExpired:
                pass
        if process.returncode:
            raise RuntimeError(f"Phase 5 {mode} exited with {process.returncode}")
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=10)


def run(client,args,extra,hw,control):
    env = environment(args,hw,control)
    service = args.broker
    config = json.loads(subprocess.check_output([*COMPOSE,"config","--format","json"],env=env))
    tag = config["services"][service]["image"]
    image = client.images.get(tag)
    if service=="redpanda":
        entry = image.attrs["Config"]["Entrypoint"]
        if entry and len(entry)==1:
            env["P5_RP_ENTRYPOINT"] = entry[0]
    deployment = dict(**resources(args),replication=1,image=tag,image_id=image.id,
                      client_image_id=client.images.get(PROJECT+"-client:1").id,
                      persistence=dict(kafka="flush.messages="+env["P5_FLUSH"],
                                       redis="AOF "+env["P5_REDIS_FSYNC"]+", noeviction",
                                       rabbitmq="Stream confirm",redpanda="write_caching_default=false")[service])
    env.update(PHASE5_BROKER_VERSION=tag,PHASE5_DEPLOYMENT=json.dumps(deployment))
    (HERE/"results").mkdir(exist_ok=True)
    (DATA/"phase5").mkdir(exist_ok=True)
    one = [*COMPOSE,"run","--no-deps","--pull","never","--rm","-T"]
    try:
        # Created before broker startup so unprivileged image users can own the FIFOs.
        monitored(client,args.mode,[*one,"--entrypoint","python","client","-c",
                  "import os; os.chmod('/meter',0o777)"],env)
        start = time.monotonic()
        monitored(client,args.mode,[*COMPOSE,"up","--wait","--wait-timeout","120","--no-deps",
                                    "--pull","never",service],env)
        env["PHASE5_STARTUP_SECONDS"] = str(time.monotonic()-start)
        identity = _broker(client,env).id
        monitored(client,args.mode,[*one,"client",args.mode,service,*extra],env,identity)
    finally:
        for c in client.containers.list(filters={"label":[f"com.docker.compose.project={PROJECT}",
                                                           "phase5.run="+env["P5_RUN"]]}):
            if c.labels.get("com.docker.compose.service") in ("client",service):
                c.stop(timeout=5 if c.labels["com.docker.compose.service"]=="client" else 30)
        subprocess.run([*COMPOSE,"down"],env=env,cwd=ROOT,check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__,allow_abbrev=False)
    parser.add_argument("mode",choices=("check","build","cleanup","prepare","init","correctness",
                                        "smoke","pilot","official","resume"))
    parser.add_argument("broker",nargs="?",choices=BROKERS)
    parser.add_argument("--profile",choices=("baseline","durable"),default="durable")
    parser.add_argument("--broker-cpu",type=int,choices=(2,4,6),default=4)
    parser.add_argument("--volumes",action="store_true")
    parser.add_argument("--size",choices=("smoke","pilot","S","M","L","all"),default="all")
    parser.add_argument("--session",default="msg1")
    args = parser.parse_args()
    extra = ["--size",args.size] if args.mode=="prepare" else ["--session",args.session]
    with ExitStack() as stack:
        if args.mode!="check":
            DATA.mkdir(exist_ok=True)
            lock = stack.enter_context((DATA/".phase5.lock").open("a+b"))
            lock.seek(0)
            if os.name=="nt":
                import msvcrt
                msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
            else:
                import fcntl
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if args.mode=="cleanup":
            subprocess.run([*COMPOSE,"down"]+(["--volumes"] if args.volumes else []),check=True)
            return
        client = stack.enter_context(closing(docker.from_env(timeout=10)))
        hw = inspect(client)
        if args.mode=="check":
            print(json.dumps(dict(hw,smoke_blockers=blockers(hw,True),
                                  official_blockers=blockers(hw,False)),indent=2))
            return
        reasons = blockers(hw,args.mode in SMALL)
        if reasons:
            parser.exit(75," / ".join(reasons)+"\n")
        if args.mode=="build":
            with tempfile.TemporaryDirectory() as folder:
                for name in ("Dockerfile","requirements.txt"):
                    shutil.copyfile(HERE/name,Path(folder)/name)
                monitored(client,"build",["docker","build","-t",PROJECT+"-client:1",folder])
            monitored(client,"build",[*COMPOSE,"pull",*BROKERS])
            return
        if args.mode=="prepare":
            monitored(client,"prepare",[sys.executable,"-m","phase5.prepare",*extra],
                      dict(os.environ,PHASE5_PREPARED_GUARD="1"))
            return
        if not args.broker or args.profile not in PROFILES[args.broker]:
            parser.error("select a broker and valid profile")
        with tempfile.TemporaryDirectory(dir=DATA,prefix="phase5-control-") as folder:
            run(client,args,extra,hw,Path(folder))


if __name__=="__main__":
    try:
        main()
    except previous.ResourcePressure as exc:
        print(exc,flush=True)
        raise SystemExit(75) from exc
