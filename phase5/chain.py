"""Windows handoff. Run python -m phase5.chain and use data_artifacts/phase5_chain/STOP
to stop at the next launch boundary. Never starts or changes earlier phases.
"""
import argparse
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path
import psutil
from datetime import datetime
import os
import re
import subprocess
import sys
import time

from . import launch, report

STATE = launch.DATA / "phase5_chain"
GOLD = launch.chain.STATE / "progress.md"
SESSION = "msg1"
RESULTS = launch.HERE / "results" / SESSION
POLL = 30
PY = sys.executable


def status(stage, detail):
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    text = f"# Phase 4 → Phase 5\n\n{stage}\n\n{detail}\n\nPID {os.getpid()} · {stamp}\n"
    tmp = STATE / "progress.tmp"
    # Readers on Windows can briefly deny replacement. Keep the old marker intact.
    for delay in (0, .05, .1, .2, .4, .8, 1.6):
        if delay:
            time.sleep(delay)
        try:
            tmp.write_text(text, encoding="utf8")
            tmp.replace(STATE / "progress.md")
            break
        except PermissionError:
            continue
    else:
        if stage=="Completed":
            raise PermissionError("Could not publish validated Phase 5 completion")
        print("Progress file busy, skipping this heartbeat", file=sys.stderr, flush=True)
    print(stamp, stage, detail, flush=True)


def boundary():
    if (STATE / "STOP").exists():
        raise SystemExit("STOP")
    if launch.previous._read("git", "branch", "--show-current") != "feat/a2-incremental-medallion":
        raise RuntimeError("Unexpected branch")


def blockers(mode):
    # Only consult the tiny local marker while earlier benchmarks are running.
    marker = GOLD.read_text(encoding="utf-8-sig").splitlines() if GOLD.exists() else []
    stage = marker[2].strip() if len(marker) > 2 else "No status"
    if stage != "Completed":
        return [f"Phase 4 · {stage}"]
    with closing(launch.docker.from_env(timeout=10)) as client:
        hw = launch.inspect(client)
    return launch.blockers(hw, mode in launch.SMALL)


def wait_for(mode, notify):
    while True:
        boundary()
        try:
            reasons = blockers(mode)
        except (OSError, launch.docker.errors.DockerException, subprocess.SubprocessError,
                RuntimeError) as exc:
            reasons = [f"Guard unavailable · {type(exc).__name__}"]
        if not reasons:
            return
        notify("Waiting", " · ".join(reasons))
        time.sleep(POLL)


def run(stage, command):
    boundary()
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    log = STATE / f"{stamp}-{stage}.log"
    status(stage, log.name)
    with log.open("xb") as out:
        child = subprocess.Popen(command, cwd=launch.ROOT, stdout=out, stderr=subprocess.STDOUT,
                                 env=dict(os.environ, PYTHONUTF8="1", PYTHONPATH="src;tests",
                                          PHASE5_CHAIN="1"))
        while child.poll() is None:
            try:
                child.wait(timeout=POLL)
            except subprocess.TimeoutExpired:
                detail = log.name
                if stage == "measure":
                    count = sum(1 for _ in RESULTS.glob("*/official/*.json"))
                    detail += f" · Q1–Q6 JSON {count}/456"
                status(stage, detail)
    if child.returncode:
        raise RuntimeError(f"{stage} failed · exit {child.returncode} · {log.name}")


def coordinate(reuse_images=False):
    wait_for("prepare", status)
    run("prepare", [PY, "-m", "phase5.launch", "prepare", "--size", "all"])
    # Rebuilding after a pilot has started can change image IDs and invalidate its lock.
    if not reuse_images and not any(RESULTS.glob("*/*/*.json")) and not any(RESULTS.glob("*/pilot/*/*.json")):
        for attempt in range(3):
            wait_for("build", status)
            try:
                run("build", [PY, "-m", "phase5.launch", "build"])
                break
            except RuntimeError:
                if attempt == 2:
                    raise
                time.sleep(POLL)
    wait_for("smoke", status)
    run("measure", ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass",
                    "-File", "phase5/measure.ps1", "-Session", SESSION, "-Python", PY])
    complete()


def attach(pid, log):
    """Observe an orphaned PowerShell driver without starting any more jobs."""
    boundary()
    if (STATE/"session.txt").read_text(encoding="ascii").strip()!=SESSION:
        raise ValueError("Session mismatch")
    if not re.fullmatch(r"[0-9-]+measure[.]log",log) or not (STATE/log).is_file():
        raise ValueError("Invalid measurement log")
    worker = psutil.Process(pid)
    args = worker.cmdline()
    if (worker.name().lower()!="powershell.exe" or Path(worker.cwd())!=launch.ROOT
            or args[-6:]!=["-File","phase5/measure.ps1","-Session",SESSION,"-Python",PY]
            or not worker.is_running()):
        raise ValueError("Unexpected measurement driver")
    with ThreadPoolExecutor(max_workers=1) as pool:
        finished = pool.submit(worker.wait)
        while not finished.done():
            count = sum(1 for _ in RESULTS.glob("*/official/*.json"))
            status("measure", f"{log} · Q1–Q6 JSON {count}/456")
            wait([finished], timeout=POLL)
        code = finished.result()
    if code!=0:
        raise RuntimeError(f"measure failed · exit {code} · {log}")
    complete()


def complete():
    gates, _ = report.summarize(report.attempts(RESULTS))
    expected = {f"{broker}-{profile}" for broker, profiles in launch.PROFILES.items()
                for profile in profiles}
    if set(gates) != expected or not all(g["complete"] for g in gates.values()):
        raise RuntimeError("Incomplete or invalid Phase 5 evidence")
    while True:
        try:
            status("Completed", f"Q0 18/18 · Q1–Q6 456/456 · phase5/reports/{SESSION}")
            return
        except PermissionError:
            boundary()
            time.sleep(POLL)


def main():
    global SESSION, RESULTS
    sys.stdout.reconfigure(encoding="utf8")
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait-for", choices=("smoke", "pilot", "correctness", "resume"))
    parser.add_argument("--session",default=SESSION)
    parser.add_argument("--reuse-images",action="store_true")
    parser.add_argument("--attach",nargs=2,metavar=("PID","LOG"))
    parser.add_argument("--carry-from",help="Copy compatible profiles from a stopped v2 session into a new one")
    args = parser.parse_args()
    if not re.fullmatch("[a-zA-Z0-9_-]{1,64}",args.session):
        parser.error("Invalid session")
    SESSION = args.session
    RESULTS = launch.HERE / "results" / SESSION
    if args.wait_for:
        wait_for(args.wait_for, lambda *parts: print(*parts, flush=True))
        return
    import msvcrt
    STATE.mkdir(parents=True, exist_ok=True)
    with (STATE / "chain.lock").open("a+b") as lock:
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        if args.attach:
            try:
                attach(int(args.attach[0]),args.attach[1])
            except RuntimeError as exc:
                status("Stopped",str(exc))
                raise
            return
        try:
            if args.carry_from:
                from .reuse import carry, session
                boundary()
                carry(session(args.carry_from), RESULTS)
                args.reuse_images = True
            (STATE/"session.txt").write_text(SESSION,encoding="ascii")
            coordinate(args.reuse_images)
        except (Exception, SystemExit) as exc:
            status("Stopped", str(exc))
            raise


if __name__ == "__main__":
    main()
