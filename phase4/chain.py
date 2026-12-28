"""Host supervisor for the existing A2 suite and the isolated Gold benchmark."""
from contextlib import closing
import csv
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import docker
import psutil

from . import launch
from .workloads import matrix

ROOT = launch.ROOT
STATE = launch.DATA/"phase4"/"chain"
P3 = ROOT/"phase3/v2/a2"
SESSION = "gold1"
RESULTS = launch.HERE/"results"/SESSION
PY = sys.executable
INTERVAL = 30


def status(stage,detail):
    text = f"{datetime.now().astimezone().isoformat(timespec='seconds')}  {stage}  {detail}"
    print(text,flush=True)
    tmp = STATE/"progress.tmp"
    tmp.write_text(f"# Phase 3 → Phase 4\n\n{stage}\n\n{detail}\n\nPID {os.getpid()} · {text.split()[0]}\n",
                   encoding="utf8")
    tmp.replace(STATE/"progress.md")


def boundary():
    if (STATE/"STOP").exists():
        raise SystemExit("STOP")
    if launch._read("git","branch","--show-current")!="feat/a2-incremental-medallion":
        raise RuntimeError("Unexpected git branch")


def valid_checks(path):
    from phase3.v2.a2.progress import plan
    expected = set(plan(19))
    if not path.exists():
        return False
    with path.open(encoding="utf-8-sig",newline="") as stream:
        rows = list(csv.DictReader(stream))
    found = {(r["engine"],r["benchmark"],r["scenario"],int(r["repeat"])) for r in rows if r["status"]=="pass"}
    return len(rows)==len(expected)==265 and found==expected


def running_p3():
    for p in psutil.process_iter(["name","cmdline"]):
        if (p.info["name"] or "").lower() not in ("powershell.exe","pwsh.exe"):
            continue
        args = p.info["cmdline"] or []
        for i,arg in enumerate(args[:-1]):
            if arg.lower()=="-file" and args[i+1].replace("\\","/").lower().endswith("phase3/v2/a2/measure.ps1"):
                return True
    with closing(docker.from_env(timeout=8)) as client:
        return launch._phase3(launch._active(client))


def run(cmd,tag):
    boundary()
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    log = STATE/f"{stamp}-{tag}.log"
    status(tag,log.name)
    with log.open("xb") as out:
        child = subprocess.Popen(cmd,cwd=ROOT,stdout=out,stderr=subprocess.STDOUT,
                                 env=dict(os.environ,PYTHONUTF8="1",PYTHONPATH="src;tests"))
        if tag=="phase3-resume":
            subprocess.Popen([PY,"-m","phase3.v2.a2.progress","--edges","19","--pid",str(child.pid),
                              "--log",str(log)],cwd=ROOT,stdout=out,stderr=subprocess.STDOUT)
        while child.poll() is None:
            try:
                child.wait(timeout=INTERVAL)
            except subprocess.TimeoutExpired:
                count = len(list((RESULTS/"official").glob("*.json")))
                status(tag,f"{log.name} · Phase 4 official JSON {count}/321")
    if child.returncode:
        raise subprocess.CalledProcessError(child.returncode,cmd)


def wait_phase3():
    attempts = 0
    while True:
        boundary()
        if running_p3():
            progress = (P3/"reports/progress.md").read_text(encoding="utf8").splitlines()
            status("Phase 3", " · ".join(line for line in progress[2:10] if "265" in line or "a2v2-" in line))
            time.sleep(INTERVAL)
            continue
        if valid_checks(P3/"reports/checks.csv"):
            return
        # Resume only existing, frozen A2 work. No second processor or alternate settings.
        if attempts>=2 or not (P3/"gate.json").exists():
            raise RuntimeError("Phase 3 incomplete, inspect the latest measurement log")
        attempts+=1
        time.sleep(10)
        if not running_p3():
            try:
                run(["powershell","-NoProfile","-ExecutionPolicy","Bypass","-File",
                     "phase3/v2/a2/measure.ps1"],"phase3-resume")
            except subprocess.CalledProcessError:
                status("Phase 3",f"Resume attempt {attempts} stopped. Checking verified results.")


def wait_resources(small):
    while True:
        boundary()
        with closing(docker.from_env(timeout=8)) as client:
            hw = launch.inspect(client)
        reasons = launch.blockers(hw,small)
        if hw["phase3_verified"]!=265 or running_p3():
            reasons.append("Phase 3 not idle and verified")
        if not reasons:
            return
        status("Waiting for Phase 4", " · ".join(reasons))
        time.sleep(60)


def finished(rows):
    expected = {(db,size,work,scenario,n,rep)
                for db in launch.DBS for size in ("S","M","L")
                for work,scenario,n in matrix("official",size)
                for rep in ([1] if work=="D0" else range(4))}
    actual = {(r["database"],r["dataset"],r["workload"],r["scenario"],r["concurrency"],r["repetition"])
              for r in rows if r["status"]=="passed" and r["correctness"] and r["error_count"]==0
              and r["mode"]=="official" and r["isolation"]=="OFFICIAL_ISOLATED"}
    return (len(rows)==len(expected)==321 and actual==expected
            and len({r["config_hash"] for r in rows})==1
            and all(len({r["dataset_hash"] for r in rows if r["dataset"]==s})==1 for s in ("S","M","L")))


def gold(reuse_images=False):
    wait_resources(False)
    run([PY,"-m","phase4.prepare"],"prepare")
    start = [PY,"-m","phase4.launch"]
    for attempt in range(0 if reuse_images else 3):
        wait_resources(False)
        try:
            run(start+["build"],"build")
            break
        except subprocess.CalledProcessError:
            if attempt==2:
                raise
            time.sleep(60)
    for mode in ("init","correctness","smoke","pilot","resume"):
        for db in launch.DBS:
            small = mode in ("init","correctness","smoke")
            while True:
                wait_resources(small)
                try:
                    run(start+[mode,db,"--session",SESSION],mode+"-"+db)
                    break
                except subprocess.CalledProcessError as exc:
                    if exc.returncode!=75:
                        raise
                    status("Waiting for Phase 4",f"Resource pressure during {mode}-{db}. Retrying in 60s.")
                    time.sleep(60)
        if mode in ("pilot","resume"):
            run([PY,"-m","phase4.report","--results",str(RESULTS)],"report-"+mode)
    rows = [json.loads(p.read_bytes()) for p in (RESULTS/"official").glob("*.json")]
    if not finished(rows):
        raise RuntimeError("Incomplete or invalid Phase 4 results, see latest report")
    status("Completed","Phase 3 265/265 · Phase 4 321/321 including warm-ups · phase4/reports")


def main():
    STATE.mkdir(parents=True,exist_ok=True)
    with (STATE/"chain.lock").open("a+b") as lock:
        import msvcrt
        lock.seek(0)
        msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
        try:
            wait_phase3()
            gold(reuse_images="--reuse-images" in sys.argv)
        except SystemExit:
            status("Stopped","STOP requested at a stage boundary")
            raise
        except Exception as exc:
            previous = (STATE/"progress.md").read_text(encoding="utf8") if (STATE/"progress.md").exists() else ""
            status("Stopped",f"{exc}\n\n{previous[:350]}")
            raise


if __name__=="__main__":
    main()
