"""Check host headroom without connecting to any broker/container."""
import os
import time
import shutil
from pathlib import Path
import psutil
from phase4.launch import _disk, GIB


def protect():
    proc = psutil.Process()
    if os.name == "nt":
        proc.nice(psutil.IDLE_PRIORITY_CLASS)
        proc.ionice(psutil.IOPRIO_VERYLOW)
    if hasattr(proc, "cpu_affinity"):
        proc.cpu_affinity(proc.cpu_affinity()[-1:])
    for key in ("POLARS_MAX_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
        os.environ[key] = "1"


def check():
    marker = Path("data_artifacts/phase5_chain/progress.md")
    stage = marker.read_text(encoding="utf8").splitlines()[2] if marker.exists() else "unknown"
    start, io = time.monotonic(), _disk()
    cpu = psutil.cpu_percent(1)
    disk = (_disk()-io)/(time.monotonic()-start)/2**20
    mem = psutil.virtual_memory().available/GIB
    usage = shutil.disk_usage(".")
    rss = psutil.Process().memory_info().rss/GIB
    print(f"Phase5 {stage}, CPU {cpu}%, free {mem:.2f}GiB, disk {disk:.1f}MiB/s, RSS {rss:.2f}GiB", flush=True)
    if (psutil.cpu_count()*(1-cpu/100)<4 or mem < 4 or disk>40
            or usage.free < usage.total*.10 or rss>1):
        raise SystemExit("WAITING_FOR_EXECUTION: insufficient spare resources")
