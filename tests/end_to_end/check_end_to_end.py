"""Check the isolated live stream, batch replay and direct Analytics visibility."""

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import time
from urllib.request import urlopen
from uuid import uuid4

from news_platform.batch.pipeline import BatchWindow, run_window
from news_platform.database.gold import GoldStore
from news_platform.streaming.relay import mongo
from news_platform.storage.medallion import Medallion
from news_platform.streaming.message import normalize_article


def check_visibility(revision, key):
    endpoint = os.getenv("PHASE7_ANALYTICS_URL", "http://127.0.0.1:18084").rstrip("/")

    def get(path):
        with urlopen(endpoint + path, timeout=12) as response:
            data = json.load(response)
        assert data["revision"] == revision, (path, data["revision"], revision)
        return data

    # There is no polling for a second database. Check the first response after commit.
    assert get("/analytics/pipeline")["result"]["silver"] == 1
    assert get("/health")["backend"] == "mongodb"
    assert get("/analytics/overview")["result"]["events"] == 1
    (event,) = get("/events/search")["result"]
    detail = get("/events/" + event["event_id"])["result"]
    assert [row["article_key"] for row in detail["members"]] == [key]
    return event["event_id"]


def dashboard_smoke(revision):
    """Run on the host with Streamlit installed, after the isolated fixture replay."""
    from streamlit.testing.v1 import AppTest

    app = AppTest.from_file(
        str(Path(__file__).resolve().parents[2] / "src/news_platform/dashboard/analytics.py")
    ).run(timeout=40)
    assert not (app.exception or app.error or app.warning), (app.exception, app.error, app.warning)
    assert app.caption[0].value == f"MongoDB Gold · Revision {revision}"
    assert app.dataframe[0].value.iloc[0]["events"] == 1
    app.sidebar.radio[0].set_value("Tìm kiếm sự kiện").run(timeout=30)
    assert not (app.exception or app.error or app.warning), (app.exception, app.error, app.warning)
    assert len(app.dataframe[0].value) == 1
    return {"dashboard_revision": revision, "events": 1, "search": 1}


def verify(timeout):
    client, db = mongo()
    try:
        store = GoldStore(db)
        store.initialize()
        storage = Medallion()
        if db.head.find_one({"_id": "gold"})["revision"] or next(storage.manifests("bronze"), None):
            raise RuntimeError("This smoke test needs an empty, isolated MongoDB and HDFS prefix")
        stamp = datetime.now(timezone.utc) - timedelta(seconds=3)
        run = uuid4().hex
        article = dict(
            source="vnexpress",
            title="Xe tải tông xe máy tại Hà Nội, một người tử vong",
            link=f"https://vnexpress.net/phase7-integration-{run}.html",
            pub_date=stamp.isoformat(),
            description=f"Khoảng 8h ngày {stamp:%d/%m/%Y}, xe tải tông xe máy trên đường Xuân Thủy, "
            "quận Cầu Giấy, Hà Nội. Một người tử vong tại hiện trường.",
            content="Một xe tải va chạm với xe máy trên đường Xuân Thủy, quận Cầu Giấy, Hà Nội, "
            "khiến một người tử vong tại chỗ.",
        )
        key = normalize_article(article.copy())["article_key"]
        start = time.monotonic()
        manifest = storage.publish("bronze", stamp.date().isoformat(), run, [article])
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            row = db.catalog.find_one({"_id": key})
            if row and row.get("silver_manifest"):
                break
            time.sleep(1)
        else:
            raise TimeoutError("RabbitMQ/Flink did not commit the fixture")
        stream_revision = row["revision"]
        stream_seconds = time.monotonic() - start
        assert row["bronze_reference"].startswith(manifest)
        assert storage.hdfs.read(row["silver_manifest"])
        assert row["accident_label"] == "accident"
        stream_event = check_visibility(stream_revision, key)
        window = BatchWindow.incremental(stamp + timedelta(seconds=1))
        batch_revision = run_window(store, storage, window, enrich=False)
        assert batch_revision > stream_revision
        batch_event = check_visibility(batch_revision, key)
        assert any(
            item["article_key"] == key
            for _, shard in storage.manifests("silver/batch")
            for item in storage.rows(shard)
        )
        assert run_window(store, storage, window, enrich=False) == batch_revision
        assert db.catalog.count_documents({"_id": key}) == 1
        assert db.catalog.find_one({"_id": key})["duplicate_status"] != "unchecked"
        return {
            "article_key": key,
            "stream_revision": stream_revision,
            "stream_event": stream_event,
            "batch_event": batch_event,
            "analytics": "mongodb",
            "batch_revision": batch_revision,
            "stream_seconds": round(stream_seconds, 3),
        }
    finally:
        client.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument(
        "--dashboard-revision", type=int, help="Only run Streamlit against this committed revision."
    )
    parser.add_argument(
        "--isolated",
        action="store_true",
        required=True,
        help="Confirm this test stack is isolated from production.",
    )
    args = parser.parse_args()
    print(
        json.dumps(
            dashboard_smoke(args.dashboard_revision)
            if args.dashboard_revision is not None
            else verify(args.timeout)
        )
    )
