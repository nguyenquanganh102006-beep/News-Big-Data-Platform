"""Exercise MongoDB commit, DuckDB synchronization and the real HTTP service."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from uuid import uuid4

from pymongo import MongoClient

from phase7.gold import GoldStore


def _read(url, path):
    with urlopen(url + path, timeout=5) as response:
        return json.load(response)


def _until(url, revision, process):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("Analytics API exited during smoke test")
        try:
            status = _read(url, "/health")
        except (HTTPError, URLError, TimeoutError):
            time.sleep(0.2)
            continue
        if status["revision"] == revision and status["revision_gap"] == 0:
            return
        time.sleep(0.2)
    raise TimeoutError(f"Analytics API did not reach revision {revision}")


def _exercise(client, name, uri, directory):
    store = GoldStore(client[name])
    store.initialize()
    now = datetime.now(timezone.utc) - timedelta(hours=1)
    event = {"_id": "e1", "country": "VN", "first_published_at": now,
             "last_published_at": now, "total_fatalities": 0, "article_count": 1}
    articles = [{"_id": "a1", "title": "Crash", "source": "example", "published_at": now}]
    links = [{"_id": "a1", "event_id": "e1", "decision": "matched"}]
    assert store.commit("initial", 0, {"events": [event], "articles": articles, "links": links},
                        {}, source="stream") == 1
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    command = [sys.executable, "-m", "phase7.analytics", "--db", name,
               "--port", str(port), "--path", str(Path(directory) / "view.duckdb")]
    process = subprocess.Popen(command, env={**os.environ, "PHASE7_MONGO_URI": uri})
    try:
        _until(url, 1, process)
        first = _read(url, "/analytics/overview")
        assert first["revision"] == 1 and first["result"]["events"] == 1
        corrected = dict(event, total_fatalities=2)
        assert store.commit("correct", 1, {"events": [corrected]}, {}, source="batch") == 2
        _until(url, 2, process)
        second = _read(url, "/analytics/overview")
        assert second["revision"] == 2 and second["result"]["total_fatalities"] == 2
        assert store.commit("delete", 2, {}, {"links": ["a1"], "events": ["e1"]}, source="batch") == 3
        _until(url, 3, process)
        third = _read(url, "/analytics/overview")
        assert third["revision"] == 3 and third["result"]["events"] == 0
        print("MongoDB -> DuckDB -> HTTP verified through three revisions")
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mongo", default=os.getenv(
        "PHASE7_MONGO_URI", "mongodb://127.0.0.1:27027/?directConnection=true"
    ))
    args = parser.parse_args()
    name = f"phase7_analytics_smoke_{uuid4().hex}"
    with MongoClient(args.mongo, tz_aware=True, serverSelectionTimeoutMS=5000) as client:
        try:
            with TemporaryDirectory() as directory:
                _exercise(client, name, args.mongo, directory)
        finally:
            client.drop_database(name)


if __name__ == "__main__":
    main()
