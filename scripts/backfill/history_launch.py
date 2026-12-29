"""Host-side safety checks, detached worker and real Streamlit validation."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from urllib.request import urlopen

ROOT = Path("data_artifacts/phase7/historical_backfill")
WORKER = "a2-history-v4"
PROJECT = "a2phase7"
DB = "phase7_live"
PREFIX = "/a2_live"
API = "http://127.0.0.1:18084"


def docker(*args):
    return subprocess.check_output(["docker", *args], encoding="utf8").strip()


def get(path):
    with urlopen(API + path, timeout=60) as res:
        return json.load(res)


def validate(status):
    from streamlit.testing.v1 import AppTest

    rev = status["revision"]
    if not status["replay_verified"] or rev < 1:
        raise ValueError("Missing first-day replay")
    os.environ["PHASE7_ANALYTICS_URL"] = API
    dashboard = Path(__file__).resolve().parents[2] / "src/news_platform/dashboard/analytics.py"
    app = AppTest.from_file(str(dashboard)).run(timeout=90)
    if app.exception or app.error or app.warning or not app.dataframe:
        raise RuntimeError(str((app.error, app.exception, app.warning))[:500])
    events = int(app.dataframe[0].value.iloc[0]["events"])
    if (
        events != status["metrics"]["events"]
        or app.caption[0].value != f"MongoDB Gold · Revision {rev}"
    ):
        raise ValueError("Unexpected Dashboard counts or revision")
    if get("/health")["revision"] != rev:
        raise ValueError("Concurrent writer detected")
    result = dict(day=status["day"], revision=rev, events=events, replay=True, dashboard=True)
    (ROOT / "pilot.json").write_text(json.dumps(result), encoding="utf8")
    (ROOT / "dashboard.ok").write_text(str(rev), encoding="ascii")
    print(result, flush=True)


def prepare_history_cache():
    """Keep a single atomic Gold commit per UTC day on the dedicated live server."""
    docker(
        "exec",
        PROJECT + "-mongo-1",
        "mongosh",
        "--quiet",
        "--eval",
        """
        const config = 'eviction_dirty_trigger=40,eviction_dirty_target=10,' +
                       'eviction_updates_trigger=35,eviction_updates_target=8';
        const cache = db.serverStatus().wiredTiger.cache['maximum bytes configured'];
        if (Number(cache) < 2 * 1024 ** 3) throw Error('Expected live cache >= 2 GiB');
        const current = db.adminCommand({getParameter:1, wiredTigerEngineRuntimeConfig:1});
        if (!current.ok) throw Error(current.errmsg);
        if (current.wiredTigerEngineRuntimeConfig !== config) {
            if (current.wiredTigerEngineRuntimeConfig) throw Error('Inspect custom WiredTiger settings');
            const result = db.adminCommand({setParameter:1, wiredTigerEngineRuntimeConfig:config});
            if (!result.ok) throw Error(result.errmsg);
        }
    """,
    )


def start():
    active = docker(
        "ps", "--filter", "label=com.docker.compose.project=" + PROJECT, "--format", "{{.Names}}"
    ).splitlines()
    if any(
        name.startswith("a2phase7-" + service + "-")
        for name in active
        for service in ("relay", "stream", "collector", "schedule", "batch")
    ):
        raise RuntimeError("Stop the live writers before starting history")
    health = get("/health")
    analytics = json.loads(docker("inspect", "a2phase7-analytics-1"))[0]
    env = dict(s.split("=", 1) for s in analytics["Config"]["Env"])
    if (
        env["PHASE7_MONGO_DB"] != DB
        or env["PHASE7_HDFS_ROOT"] != PREFIX
        or health["backend"] != "mongodb"
    ):
        raise RuntimeError("Analytics not attached to the live namespace")
    if shutil.disk_usage(ROOT).free < 10 * 1024**3:
        raise RuntimeError("Under 10 GiB available on host")
    if docker("ps", "-a", "--filter", "name=^/" + WORKER + "$", "--format", "{{.Names}}"):
        if docker("inspect", "-f", "{{.State.Running}}", WORKER) != "true":
            raise RuntimeError("Inspect and rename stopped worker before resuming")
    else:
        prepare_history_cache()
        print(
            docker(
                "run",
                "-d",
                "--name",
                WORKER,
                "--network",
                "a2phase7_default",
                "--cpus=8",
                "--memory=4352m",
                "--memory-swap=4352m",
                "-v",
                str(ROOT.resolve()) + ":/history",
                "-v",
                "a2phase7_models:/app/data/models/fastembed",
                "-e",
                "PHASE7_MONGO_DB=" + DB,
                "-e",
                "PHASE7_HDFS_ROOT=" + PREFIX,
                "-e",
                "PHASE7_MONGO_URI=" + env["PHASE7_MONGO_URI"],
                "-e",
                "PHASE7_WEBHDFS=" + env["PHASE7_WEBHDFS"],
                "-e",
                "PHASE7_ANALYTICS_URL=http://analytics:8084",
                "-e",
                "POLARS_MAX_THREADS=8",
                "-e",
                "HF_HUB_OFFLINE=1",
                analytics["Config"]["Image"],
                "python",
                "-u",
                "-m",
                "scripts.backfill.history_runner",
                "--database",
                DB,
                "--root",
                PREFIX,
            ),
            flush=True,
        )
    while docker("inspect", "-f", "{{.State.Running}}", WORKER) == "true":
        if (ROOT / "status.json").exists():
            status = json.loads((ROOT / "status.json").read_bytes())
            if status["state"] == "await_dashboard":
                validate(status)
                return
            if status["verified"]:
                return
        time.sleep(5)
    raise RuntimeError("Check docker logs " + WORKER)


if __name__ == "__main__":
    while not (ROOT / "inventory.json").exists():
        ready = ROOT / "inventory.ready.json"
        if ready.exists():
            latest = json.loads(ready.read_bytes())["latest"]
            if (ROOT / "input" / f"{latest}.parquet").exists():
                break
        time.sleep(5)
    start()
