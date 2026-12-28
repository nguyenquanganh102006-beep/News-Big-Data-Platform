"""Local Phase 5 handoff. The final automatic step is the pilot report."""
import argparse
from contextlib import contextmanager
from datetime import datetime
import os
from pathlib import Path
import subprocess
import sys
import time

from .resume import session

STATE = Path("data_artifacts/phase6_chain")
PREVIOUS = Path("data_artifacts/phase5_chain")
POLL = 30


def status(name, stage, detail):
    stamp = datetime.now().astimezone().isoformat(timespec="seconds")
    path = STATE/"progress.md"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(f"# Phase 6 · {name}\n\n{stage}\n\n{detail}\n\nPID {os.getpid()} · {stamp}\n",
                   encoding="utf8")
    tmp.replace(path)


@contextmanager
def exclusive():
    STATE.mkdir(parents=True, exist_ok=True)
    with (STATE/"chain.lock").open("a+b") as stream:
        stream.seek(0)
        if os.name=="nt":
            import msvcrt
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def prior_blocker(root):
    try:
        lines = (root/"progress.md").read_text(encoding="utf-8-sig").splitlines()
        prior = (root/"session.txt").read_text(encoding="ascii").strip()
    except FileNotFoundError:
        return "Phase 5 · chưa có trạng thái"
    if len(lines)<5 or not prior:
        return "Phase 5 · thiếu thông tin phiên"
    if lines[2]!="Completed" or not lines[4].endswith("phase5/reports/"+prior):
        return f"Phase 5 · {prior} · {lines[2]} · {lines[4]}"
    return None


def blocker(stage):
    previous = prior_blocker(PREVIOUS)
    if previous:
        return previous
    if subprocess.check_output(["git","branch","--show-current"],text=True).strip()!="feat/a2-incremental-medallion":
        raise RuntimeError("Unexpected branch")
    from .launch import guard
    from contextlib import closing
    import docker
    try:
        guard(stage)
        with closing(docker.from_env(timeout=10)) as client:
            if client.containers.list():
                return "Docker còn container hoạt động"
            info = client.info()
            if info["NCPU"]<8 or info["MemTotal"]<6*2**30:
                return "Docker cần 8 CPU và 6 GiB RAM khả dụng cho môi trường"
    except (SystemExit, docker.errors.DockerException) as exc:
        return str(exc)
    return None


def steps(name):
    folder = session(name)
    # A scope reduction can leave a complete pilot behind an interrupted
    # engine. Forecast revalidates every checkpoint and host log before use.
    from .workloads import CONFIG, cells
    if (folder/"lock.json").is_file() and all(
        (folder/(cell["cell"]+"-1")/"passed.json").is_file()
        for stage in ("correctness","pilot") for eng in CONFIG["engines"]
        for cell in cells(stage,eng)
    ):
        yield "forecast", ["benchmark.pilot","--session",name]
        yield "summary", ["benchmark.summary","--session",name]
        return
    for size in ("S","M","L"):
        yield "dataset-"+size, ["datasets.builder","--size",size,"--axis","e2e"]
        yield "check-"+size, ["benchmark.check_inputs","--size",size]
    yield "check-local", ["engines.check_local"]
    for stage in ("prepare","correctness","pilot"):
        if stage=="prepare" and (folder/"lock.json").exists():
            continue
        yield stage, ["benchmark.launch","--session",name,"--stage",stage]
    yield "forecast", ["benchmark.pilot","--session",name]
    yield "summary", ["benchmark.summary","--session",name]


def coordinate(name):
    for stage, args in steps(name):
        while True:
            if (STATE/"STOP").exists():
                status(name,"STOPPED",stage)
                return
            reason = blocker(stage)
            if reason:
                status(name,"WAITING_FOR_EXECUTION",reason)
                time.sleep(POLL)
                continue
            path = STATE/f"{name}-{time.time_ns()}-{stage}.log"
            status(name, stage, path.name)
            with path.open("xb") as log:
                result = subprocess.run([sys.executable,"-u","-m","phase6."+args[0],*args[1:]],
                                        stdout=log,stderr=subprocess.STDOUT,
                                        env=dict(os.environ,PYTHONUTF8="1"))
            if result.returncode==0:
                break
            with path.open("rb") as log:
                log.seek(max(0,path.stat().st_size-2048))
                tail = log.read().decode("utf8","replace").strip().splitlines()
            if tail and tail[-1].startswith(("WAITING_FOR_EXECUTION:", "Phase 5 still active")):
                status(name,"WAITING_FOR_EXECUTION",tail[-1])
                time.sleep(POLL)
                continue
            raise RuntimeError(f"{stage} · exit {result.returncode} · {path.name}")
    status(name,"WAITING_FOR_APPROVAL",str(session(name)/"forecast-v3.json"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--session", required=True)
    name = parser.parse_args().session
    session(name)
    with exclusive():
        try:
            coordinate(name)
        except Exception as exc:
            status(name,"FAILED",str(exc))
            raise


if __name__=="__main__":
    main()
