"""Verify direct, revision-consistent Analytics HTTP reads in a disposable database."""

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
from urllib.error import URLError
from urllib.request import Request, urlopen
from uuid import uuid4

from pymongo import MongoClient

from news_platform.database.gold import GoldStore


def _read(url, path, revision, post=None):
    request = Request(
        url + path,
        data=None if post is None else json.dumps(post).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urlopen(request, timeout=10) as response:
        payload = json.load(response)
    assert payload["revision"] == revision, (path, payload)
    return payload["result"]


def _ready(url, process):
    deadline = time.monotonic() + 35
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("Analytics API exited during smoke test")
        try:
            with urlopen(url + "/health", timeout=5) as response:
                status = json.load(response)
        except (URLError, TimeoutError):
            time.sleep(0.2)
            continue
        assert status["revision"] == 0 and status["backend"] == "mongodb", status
        return
    raise TimeoutError("Analytics HTTP listener did not start")


def _exercise(client, name, uri, directory):
    store = GoldStore(client[name])
    store.initialize()
    now = datetime.now(timezone.utc) - timedelta(hours=1)
    event = {
        "_id": "e1",
        "country": "Vietnam",
        "first_published_at": now,
        "last_published_at": now,
        "total_fatalities": 0,
        "total_injuries": 1,
        "incident_date": now.date().isoformat(),
        "article_count": 1,
        "province": "Hà Nội",
        "city": "Hanoi",
        "vehicles_involved": ["car"],
    }
    other = dict(
        event,
        _id="e2",
        total_fatalities=1,
        incident_date=None,
        province="Đà Nẵng",
        city="Da Nang",
        vehicles_involved=["bus"],
    )
    articles = [
        dict(
            _id="a1",
            title="Tai nạn",
            source="alpha",
            language="vi",
            published_at=now,
            extraction_payload={},
        ),
        dict(
            _id="a2",
            title="Crash",
            source="beta",
            language="en",
            published_at=now,
            extraction_payload={},
        ),
    ]
    links = [dict(_id=f"a{i}", event_id=f"e{i}", decision="new_event") for i in (1, 2)]
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    command = [
        sys.executable,
        "-m",
        "news_platform.analytics.api",
        "--db",
        name,
        "--port",
        str(port),
    ]
    root = Path(__file__).resolve().parent.parent
    env = dict(
        os.environ, PHASE7_MONGO_URI=uri, PYTHONPATH=os.pathsep.join(map(str, (root, root / "src")))
    )
    process = subprocess.Popen(command, cwd=directory, env=env)
    try:
        _ready(url, process)
        assert (
            store.commit(
                "initial",
                0,
                {"events": [event, other], "articles": articles, "links": links},
                {},
                source="stream",
            )
            == 1
        )
        # No waiting or retrying after any commit. The first request must see it.
        first = _read(url, "/analytics/overview", 1)
        assert first["events"] == 2 and first["total_fatalities"] == 1, first
        assert sum(r["events"] for r in _read(url, "/analytics/time-series?grain=day", 1)) == 2
        geo = _read(url, "/analytics/geography", 1)
        assert {(r["province"], r["city"]) for r in geo} == {
            ("Hà Nội", "Hanoi"),
            ("Đà Nẵng", "Da Nang"),
        }
        assert _read(url, "/analytics/severity?vehicle=bus", 1) == {"Có tử vong": 1}
        assert _read(url, "/analytics/overview?vehicle=car", 1)["events"] == 1
        sources = _read(url, "/analytics/sources", 1)
        assert {r["source"]: r["events"] for r in sources} == {"alpha": 1, "beta": 1}
        assert _read(url, "/events/search?term=crash", 1)[0]["event_id"] == "e2"
        for i in (0, 1):
            page = _read(url, f"/events/search?sort=event_id&limit=1&offset={i}", 1)
            assert [r["event_id"] for r in page] == [f"e{i + 1}"]
        assert _read(url, "/events/e1", 1)["members"][0]["article_key"] == "a1"
        assert (
            _read(url, "/analytics/Q8", 1, {"event_id": "e2"})[0]["members"][0]["article_key"]
            == "a2"
        )
        with urlopen(url + "/analytics/data-quality", timeout=10) as response:
            quality = json.load(response)
        assert (quality["revision"], quality["known_records"], quality["total_records"]) == (
            1,
            1,
            2,
        )
        corrected = dict(event, total_fatalities=2)
        assert store.commit("correct", 1, {"events": [corrected]}, {}, source="batch") == 2
        second = _read(url, "/analytics/overview", 2)
        assert second["events"] == 2 and second["total_fatalities"] == 3
        assert (
            store.commit("delete", 2, {}, {"links": ["a1"], "events": ["e1"]}, source="batch") == 3
        )
        third = _read(url, "/analytics/overview", 3)
        assert third["events"] == 1 and third["total_fatalities"] == 1
        assert not list(Path(directory).rglob("*.duckdb*"))
        print(
            json.dumps(
                dict(
                    backend="mongodb",
                    revisions=[1, 2, 3],
                    events=[2, 2, 1],
                    fatalities=[1, 3, 1],
                    analytics_files=0,
                    status="passed",
                )
            )
        )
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
    parser.add_argument(
        "--mongo",
        default=os.getenv("PHASE7_MONGO_URI", "mongodb://127.0.0.1:27027/?directConnection=true"),
    )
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
