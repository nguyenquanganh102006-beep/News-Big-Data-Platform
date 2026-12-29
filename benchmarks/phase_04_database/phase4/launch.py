"""Host-side isolated Phase 4 launcher. Requires psutil and the Docker SDK."""
import argparse
from contextlib import ExitStack
import csv
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import subprocess
import tempfile
import time

import docker
import psutil

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
DATA = ROOT/"data_artifacts"
PROJECT = "a2phase4gold"
DBS = ("duckdb", "postgres", "mongodb")
COMPOSE = ["docker", "compose", "--project-name", PROJECT, "--file", str(HERE/"docker-compose.yml")]
GIB = 1024**3


def _read(*cmd):
    return subprocess.check_output(cmd, cwd=ROOT, timeout=12, text=True, encoding="utf8").strip()


def _linux():
    paths = ("/proc/meminfo", "/proc/vmstat")
    if os.name == "nt":
        # Never boot a stopped WSL distribution merely to check its resources.
        running = _read("wsl.exe", "--list", "--running", "--quiet").replace("\0", "")
        if "docker-desktop" not in running.split():
            raise RuntimeError("Cannot observe Docker Desktop WSL memory")
        text = _read("wsl.exe", "-d", "docker-desktop", "--", "cat", *paths)
    else:
        text = "\n".join(Path(p).read_text() for p in paths)
    fields = {row[0].rstrip(":"): int(row[1]) for line in text.splitlines() if (row := line.split())}
    return dict(available=fields["MemAvailable"]*1024,
                swap=(fields["SwapTotal"]-fields["SwapFree"])*1024,
                swap_pages=fields["pswpin"]+fields["pswpout"],
                swap_out=fields["pswpout"])


def _active(client):
    return [{"name": c.name, "cpu": c.attrs["HostConfig"]["NanoCpus"]/1e9,
             "ram": c.attrs["HostConfig"]["Memory"],
             "project": c.labels.get("com.docker.compose.project"),
             "service": c.labels.get("com.docker.compose.service")}
            for c in client.containers.list()]


def _phase3(containers):
    return any(c["project"]=="a2p3" and c["service"]!="kafka" for c in containers)


def _disk():
    counters = psutil.disk_io_counters()
    return counters.read_bytes + counters.write_bytes


def lock_project(stack):
    # Advisory OS lock closes automatically even on a crashed launcher.
    DATA.mkdir(exist_ok=True)
    lock = stack.enter_context((DATA/".phase4.lock").open("a+b"))
    lock.seek(0)
    if os.name=="nt":
        import msvcrt
        msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
    else:
        import fcntl
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)


def inspect(client):
    info = client.info()
    host = psutil.virtual_memory()
    containers = _active(client)
    processes = sorted(((p.info["memory_info"].rss, p.pid, p.info["name"])
                        for p in psutil.process_iter(["name", "memory_info"]) if p.info["memory_info"]),
                       reverse=True)
    checks = ROOT/"phase3/v2/a2/reports/checks.csv"
    passed = set()
    if checks.exists():
        with checks.open(encoding="utf8", newline="") as stream:
            passed = {(r["engine"], r["benchmark"], r["scenario"], r["repeat"])
                      for r in csv.DictReader(stream) if r["status"]=="pass"}
    progress = checks.with_name("progress.md")
    before, stamp = _disk(), time.monotonic()
    busy = psutil.cpu_percent(.5)
    io = (_disk()-before)/(time.monotonic()-stamp)
    return dict(host=platform.platform(), host_cpu=psutil.cpu_count(), host_ram=host.total,
                host_available=host.available, host_swap=psutil.swap_memory().used,
                cpu_percent=busy, disk_free=shutil.disk_usage(ROOT).free, disk_bytes_per_s=io,
                engine_cpu=info["NCPU"], engine_ram=info["MemTotal"],
                cgroup=info.get("CgroupVersion"), linux=_linux(), containers=containers,
                largest_processes=processes[:6], phase3_active=_phase3(containers),
                phase3_verified=len(passed),
                progress=progress.read_text(encoding="utf8").splitlines()[:5] if progress.exists() else [])


SMALL_MIB = 1024


def blockers(hw, small, small_mib=SMALL_MIB):
    reasons = []
    if any(c["project"]==PROJECT for c in hw["containers"]):
        reasons.append("Another Phase 4 configuration is active")
    if hw["phase3_active"]:
        # No reliable signal for the throughput of each live Phase 3 step.
        # A momentary CPU dip cannot establish that resource isolation is safe.
        reasons.append("Phase 3 processor active, slowdown cannot be monitored reliably")
    if not small and hw["phase3_verified"]!=265:
        reasons.append("Phase 3 has not verified all 265 runs")
    if str(hw["cgroup"])!="2":
        reasons.append("cgroup v2 is required")
    idle = min(hw["engine_cpu"], hw["host_cpu"]*(1-hw["cpu_percent"]/100))
    if idle < (4 if small else 8):
        reasons.append("Insufficient idle logical CPUs")
    minimum = 3*GIB + small_mib*1024**2 if small else 2*GIB
    if hw["host_available"] < minimum:
        reasons.append(f"Host RAM {hw['host_available']/GIB:.2f} GiB available, need {minimum/GIB:.2f}")
    if min(hw["engine_ram"],hw["linux"]["available"]) < 5*GIB:
        reasons.append("Insufficient Linux VM headroom")
    if hw["disk_free"] < 10*GIB or hw["disk_bytes_per_s"] > 100*1024**2:
        reasons.append("Disk capacity or bandwidth pressure")
    return reasons


def environment(mode, db, hardware):
    small = mode in ("init", "correctness", "smoke")
    cpu, mem = (2, SMALL_MIB) if small else (8, 5120)
    server_cpu, server_mem = (1,512) if small else (4,2560)
    if db=="duckdb":
        client_cpu, client_mem = cpu, mem
    else:
        client_cpu, client_mem = cpu-server_cpu, mem-server_mem
    env = dict(os.environ, GIT_COMMIT=_read("git","rev-parse","HEAD"), PHASE4_DB=db,
               PHASE4_CPU=str(cpu), PHASE4_RAM_BYTES=str(mem*1024**2),
               P4_CLIENT_CPU=str(client_cpu), P4_CLIENT_MIB=str(client_mem),
               P4_SERVER_CPU=str(server_cpu), P4_SERVER_MIB=str(server_mem),
               P4_WT_GIB="0.25" if small else "0.75",
               PHASE4_ISOLATION="OFFICIAL_ISOLATED" if mode in ("official","resume")
               else "PRELIMINARY_NON_ISOLATED",
               PHASE4_HARDWARE=json.dumps(hardware,separators=(",",":")))
    (DATA/"phase4").mkdir(exist_ok=True,parents=True)
    (HERE/"results").mkdir(exist_ok=True)
    if db=="postgres":
        password = DATA/".phase4-pg-password"
        if not password.exists():
            with password.open("x") as file:
                file.write(secrets.token_hex(24))
        env["P4_PASSWORD"] = password.read_text().strip()
    return env


class ResourcePressure(RuntimeError):
    pass


def swap_pressure(current, last):
    # VM-wide page-ins can simply restore a cold executable. Stop on any
    # new swap-out or a burst of reads. Container swap stays disabled.
    return (current["swap_out"] > last["swap_out"] or
            current["swap_pages"]-last["swap_pages"] >= 256)


def guard(client, process, small):
    last = _linux()
    before, stamp = _disk(), time.monotonic()
    psutil.cpu_percent()
    while process.poll() is None:
        try:
            return process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            pass
        current = _linux()
        io, now = _disk(), time.monotonic()
        if _phase3(_active(client)):
            raise RuntimeError("Phase 3 restarted")
        host = psutil.virtual_memory().available
        idle = psutil.cpu_count()*(1-psutil.cpu_percent()/100)
        rate = (io-before)/(now-stamp)/1024**2
        swap = current["swap_pages"]-last["swap_pages"]
        if (swap_pressure(current,last) or current["available"] < (3*GIB if small else 256*1024**2)
                or host < (3*GIB if small else 512*1024**2)
                or (small and (idle<2 or rate>100))):
            raise ResourcePressure(f"host={host/GIB:.2f}GiB VM={current['available']/GIB:.2f}GiB "
                                   f"idle={idle:.1f} disk={rate:.1f}MiB/s swap_pages={swap} swap_out={current['swap_out']-last['swap_out']}")
        last, before, stamp = current, io, now
    return process.returncode


def run(client, mode, db, args, hw):
    env = environment(mode,db,hw)
    small = mode in ("init","correctness","smoke")
    def monitored(*options):
        proc = subprocess.Popen([*COMPOSE,*options], env=env, cwd=ROOT)
        try:
            if guard(client,proc,small):
                raise RuntimeError(f"Phase 4 {mode} failed")
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=10)
    try:
        start = time.monotonic()
        if db!="duckdb":
            monitored("up","--wait","--wait-timeout","120","--pull","never","--no-deps",db)
            env["PHASE4_STARTUP_SECONDS"] = str(time.monotonic()-start)
        else:
            env["PHASE4_STARTUP_SECONDS"] = ""
        monitored("run","--rm","--no-deps","--pull","never","-T","client",mode,db,*args)
    finally:
        # A detached one-off runner can survive a terminated compose CLI.
        for c in client.containers.list(filters={"label":f"com.docker.compose.project={PROJECT}"}):
            if c.labels.get("com.docker.compose.service")=="client":
                c.stop(timeout=2)
        subprocess.run([*COMPOSE,"down"],env=env,cwd=ROOT,check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("check","build","cleanup","init","correctness",
                                         "smoke","pilot","official","resume"))
    parser.add_argument("database", nargs="?", choices=DBS)
    parser.add_argument("--volumes",action="store_true")
    args, extra = parser.parse_known_args()
    with ExitStack() as stack:
        if args.mode!="check":
            lock_project(stack)
        client = docker.from_env(timeout=8)
        stack.callback(client.close)
        if args.mode=="cleanup":
            subprocess.run([*COMPOSE,"down"]+(["--volumes"] if args.volumes else []),check=True)
            return
        hw = inspect(client)
        if args.mode=="check":
            print(json.dumps(dict(hw,smoke_blockers=blockers(hw,True),
                                  official_blockers=blockers(hw,False)),indent=2))
            return
        reasons = blockers(hw,args.mode in ("init","correctness","smoke"))
        if reasons:
            parser.exit(75," / ".join(reasons)+"\n")
        if args.mode=="build":
            # The build context always contains just these two files.
            with tempfile.TemporaryDirectory() as folder:
                for name in ("Dockerfile","requirements.txt"):
                    shutil.copyfile(HERE/name,Path(folder)/name)
                subprocess.run(["docker","build","-t",PROJECT+"-client:1",folder],check=True)
            subprocess.run([*COMPOSE,"pull","postgres","mongodb"],check=True)
            return
        if not args.database:
            parser.error("select a database")
        run(client,args.mode,args.database,extra,hw)


if __name__=="__main__":
    try:
        main()
    except ResourcePressure as exc:
        print(f"Resource pressure {exc}",flush=True)
        raise SystemExit(75) from exc
