"""Queue immutable crawl waves behind the offline historical worker."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import time

from news_platform.matching.locking import writer_lock
from .history_inventory import atomic
from .history_layout import ROOT, WORKER, DB, PREFIX, PROFILE, SUPPLEMENT
from .history_launch import docker, get, validate_image
from .supplement_stage import stage

QUEUE = ROOT / "supplement"
SOURCE = Path("data/bronze/supplement/history_2026")
CRAWL = Path("data_artifacts/supplement_2026/progress.json")


def read(path):
    return json.loads(path.read_bytes()) if path.exists() else {}


def report(state, **values):
    data = dict(
        state=state,
        updated=datetime.now(timezone.utc).isoformat(),
        crawl_saved=read(CRAWL).get("saved"),
        **values,
    )
    atomic(QUEUE / "queue.json", data)
    print(data, flush=True)


def ready(status, running, exit_code):
    return (
        not running
        and exit_code == 0
        and status.get("state") == "complete"
        and not status.get("pending_days")
    )


def launch(index, base, parent, status):
    names = docker("ps", "--format", "{{.Names}}").splitlines()
    if any(
        name.startswith(
            (
                "a2-history-",
                "a2-supplement-",
                "a2phase7-collector-",
                "a2phase7-schedule-",
                "a2phase7-batch-",
                "a2phase7-stream-",
                "a2phase7-relay-",
            )
        )
        for name in names
    ):
        raise RuntimeError("Another live writer is active")
    health = get("/health")
    if health.get("backend") != "mongodb" or (
        not status and health["revision"] != parent["revision"]
    ):
        raise RuntimeError("Unexpected Gold backend or revision")
    env = dict(item.split("=", 1) for item in base["Config"]["Env"])
    if (
        env["PHASE7_MONGO_DB"] != DB
        or env["PHASE7_HDFS_ROOT"] != PREFIX
        or env["HF_HUB_OFFLINE"] != "1"
    ):
        raise RuntimeError("Wrong history destination")
    validate_image(base["Image"], parent)
    name = f"{SUPPLEMENT}-{index:06d}"
    if name in docker("ps", "-a", "--format", "{{.Names}}").splitlines():
        if docker("inspect", "-f", "{{.Image}}", name) != base["Image"]:
            raise RuntimeError("Unexpected worker image")
        docker("start", name)
        return name
    options = base["HostConfig"]
    keys = [
        k for k in env if k.startswith("PHASE7_") or k in ("POLARS_MAX_THREADS", "HF_HUB_OFFLINE")
    ]
    cmd = [
        "docker",
        "run",
        "-d",
        "--name",
        name,
        "--network",
        options["NetworkMode"],
        "--cpus",
        str(options["NanoCpus"] / 1e9),
        "--cpu-shares",
        str(options["CpuShares"]),
        "--memory",
        str(options["Memory"]),
        "--memory-swap",
        str(options["MemorySwap"]),
        "-v",
        str(ROOT.resolve()) + ":/history",
        "-e",
        "PHASE7_HISTORY_PROFILE=" + PROFILE,
        "-v",
        "a2phase7_models:/app/data/models/fastembed",
        *(arg for k in keys for arg in ("-e", k)),
        base["Image"],
        "python",
        "-B",
        "-u",
        "-m",
        "scripts.backfill.supplement_worker",
        str(index),
    ]
    subprocess.run(cmd, env={**os.environ, **{k: env[k] for k in keys}}, check=True)
    return name


def run():
    index = 1
    while True:
        wave = QUEUE / f"{index:06d}"
        if not (wave / "delta.json").exists():
            crawl = read(CRAWL)
            if (
                index > 1
                and crawl.get("status") == "running"
                and crawl["saved"] - read(QUEUE / "watermark.json").get("saved", 0) < 100000
            ):
                report("waiting_for_more_crawl", next_wave=index)
                time.sleep(60)
                continue
            report("staging", wave=index)
            result = stage(ROOT, SOURCE)
            atomic(QUEUE / "watermark.json", dict(saved=crawl["saved"]))
            if result is None:
                if crawl.get("status") in ("accessible_sources_exhausted", "paused"):
                    report("paused" if crawl["status"] == "paused" else "complete", waves=index - 1)
                    return
                time.sleep(60)
                continue
            if result.resolve() != wave.resolve():
                raise RuntimeError("Missing wave in queue")
        delta = read(wave / "delta.json")
        previous = ROOT if index == 1 else QUEUE / f"{index - 1:06d}"
        predecessor = WORKER if index == 1 else f"{SUPPLEMENT}-{index - 1:06d}"
        name = f"{SUPPLEMENT}-{index:06d}"
        launched = False
        while True:
            parent = read(previous / "status.json")
            status = read(wave / "status.json")
            info = dict(
                wave=index,
                queued_articles=delta["unique_articles"],
                days=len(delta["daily"]),
                previous=predecessor,
                previous_state=parent.get("state"),
                verified_windows=len(status.get("verified", [])),
                day=status.get("day"),
                catalog=status.get("metrics", {}).get("silver"),
            )
            if status.get("state") == "complete":
                report("wave_complete", **info)
                break
            running = docker("ps", "--format", "{{.Names}}").splitlines()
            if name in running:
                launched = True
                report("processing", **info)
            elif launched:
                if read(wave / "status.json").get("state") != "complete":
                    report("worker_failed", **info)
                    raise RuntimeError("Check docker logs " + name)
                continue
            elif predecessor in running or parent.get("state") != "complete":
                report("waiting_for_previous", **info)
            else:
                prior = json.loads(docker("inspect", predecessor))[0]["State"]
                if not ready(parent, prior["Running"], prior["ExitCode"]):
                    raise RuntimeError("Unclean previous worker exit")
                base = json.loads(docker("inspect", WORKER))[0]
                launch(index, base, parent, status)
                launched = True
                report("started", **info)
            time.sleep(30)
        index += 1


if __name__ == "__main__":
    with writer_lock(QUEUE / "dispatcher"):
        run()
