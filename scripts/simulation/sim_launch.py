"""Run the isolated simulation ahead of history, without switching the live API."""

import json
import hashlib
from pathlib import Path
import time

from scripts.backfill.history_launch import docker, WORKER

FOLDER = Path("data_artifacts/phase7/sim124")
HISTORY = FOLDER.parent / "historical_backfill" / "status.json"
NAME = "a2-sim124"


def freeze_parents():
    """Freeze the original extract once. Never substitute a more recent revision."""
    from pymongo import MongoClient

    FOLDER.mkdir(parents=True, exist_ok=True)
    target = FOLDER / "parents.jsonl"
    if target.exists():
        return
    fields = "article_key source title description content link pub_date language".split()
    tmp = target.with_suffix(".tmp")
    with MongoClient("mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2") as client:
        with (
            client.start_session(snapshot=True) as session,
            tmp.open("w", encoding="utf8", newline="\r\n") as out,
        ):
            rows = client.phase7_live.extracted.find(
                {"revision": {"$lte": 124}}, dict.fromkeys(fields, 1), session=session
            ).sort("_id")
            for row in rows:
                out.write(json.dumps({k: row.get(k) for k in fields}, ensure_ascii=False) + "\n")
    if (
        hashlib.sha256(tmp.read_bytes()).hexdigest()
        != "0249338f5bf50b0b526db13e0a0158d175107873e82c57a21f2df4de16bdbd40"
    ):
        raise RuntimeError("Restore the original revision 124 extract before replaying")
    tmp.replace(target)


def state(path):
    return json.loads(path.read_bytes()) if path.exists() else {}


def running(name):
    return docker("inspect", "-f", "{{.State.Running}}", name) == "true"


def launch():
    if (FOLDER / "direct.lock").exists():
        raise RuntimeError(
            "Direct Gold publication selected. Use scripts.simulation.sim_direct to resume."
        )
    freeze_parents()
    config = json.loads(docker("inspect", WORKER))[0]
    env = dict(s.split("=", 1) for s in config["Config"]["Env"])
    if env["PHASE7_MONGO_DB"] != "phase7_live":
        raise RuntimeError("Unexpected history namespace")
    args = [
        "--network",
        "a2phase7_default",
        "-v",
        str(Path("scripts").resolve()) + ":/app/scripts:ro",
        "-v",
        str(Path("src").resolve()) + ":/app/src:ro",
        "-e",
        "PHASE7_MONGO_DB=phase7_sim124",
        "-e",
        "PHASE7_HDFS_ROOT=/a2_sim124",
        "-e",
        "PHASE7_MONGO_URI=" + env["PHASE7_MONGO_URI"],
        "-e",
        "PHASE7_WEBHDFS=" + env["PHASE7_WEBHDFS"],
        "-e",
        "HF_HUB_OFFLINE=1",
        "-e",
        "POLARS_MAX_THREADS=8",
    ]
    if not docker("ps", "-a", "-q", "--filter", "name=^/" + NAME + "$"):
        if (FOLDER / "go").exists():
            raise RuntimeError("Inspect previous handoff before recreating worker")
        print(
            docker(
                "run",
                "-d",
                "--name",
                NAME,
                *args,
                "--memory=4352m",
                "--memory-swap=4352m",
                "--cpus=8",
                "-v",
                str(FOLDER.resolve()) + ":/sim",
                "-v",
                "a2phase7_models:/app/data/models/fastembed",
                config["Image"],
                "python",
                "-u",
                "-m",
                "scripts.simulation.sim_run",
            )
        )
    elif not running(NAME) and state(FOLDER / "status.json").get("state") != "complete":
        if running(WORKER) and (FOLDER / "go").exists():
            raise RuntimeError("History active with an existing handoff")
        docker("start", NAME)

    if not (FOLDER / "go").exists():
        while state(FOLDER / "status.json").get("state") != "ready":
            if not running(NAME):
                raise RuntimeError("Inspect preparation logs")
            time.sleep(2)
        initial = state(HISTORY)["revision"]
        while running(WORKER) and state(HISTORY)["revision"] == initial:
            time.sleep(0.5)
        if not running(NAME) or state(HISTORY).get("state") == "error":
            raise RuntimeError("Inspect worker status before handoff")
        if running(WORKER):
            docker("stop", "-t", "10", WORKER)
        (FOLDER / "go").write_text(str(state(HISTORY)["revision"]))
        print("Simulation running, history checkpoint", state(HISTORY)["revision"])
    from pymongo import MongoClient
    from pymongo.errors import AutoReconnect
    from scripts.simulation.sim_publish import initialize, sync

    with MongoClient(
        "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2",
        serverSelectionTimeoutMS=5000,
    ) as client:
        initialize(client.phase7_live)
        while True:
            result = state(FOLDER / "status.json")
            confirmed = max((r["revision"] for r in result["completed"].values()), default=0)
            try:
                published = sync(client, confirmed)
            except AutoReconnect:
                time.sleep(10)
                continue
            if published:
                if not docker("ps", "-a", "-q", "--filter", "name=^/a2-merged-api$"):
                    docker(
                        "run",
                        "-d",
                        "--name",
                        "a2-merged-api",
                        *args,
                        "--memory=768m",
                        "-e",
                        "PHASE7_MONGO_DB=phase7_live",
                        "-e",
                        "PHASE7_HDFS_ROOT=/a2_live",
                        "-p",
                        "127.0.0.1:18086:8084",
                        config["Image"],
                        "python",
                        "-m",
                        "news_platform.analytics.api",
                        "--merged",
                        "--host",
                        "0.0.0.0",
                    )
                elif not running("a2-merged-api"):
                    docker("start", "a2-merged-api")
                if not (FOLDER / "merged.ready").exists():
                    (FOLDER / "merged.ready").touch()
            if result["state"] == "complete" and published == confirmed:
                break
            if not running(NAME) and state(FOLDER / "status.json")["state"] != "complete":
                raise RuntimeError("Simulation stopped before completion")
            time.sleep(10)
    result = state(FOLDER / "status.json")
    if result.get("state") != "complete" or result["processed"] != 104490:
        raise RuntimeError("Simulation incomplete. Inspect logs before retrying.")
    if not running(WORKER) and state(HISTORY)["state"] != "complete":
        print("Resuming history", docker("start", WORKER))
    print(result["counts"])


if __name__ == "__main__":
    launch()
