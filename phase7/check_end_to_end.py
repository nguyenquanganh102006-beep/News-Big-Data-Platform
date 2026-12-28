"""Verify Bronze → Flink → MongoDB and the batch replay boundary on a fixture."""
from datetime import datetime, timedelta, timezone
import json
import time
from uuid import uuid4

from phase7.batch import BatchWindow, run_window
from phase7.gold import GoldStore
from phase7.relay import mongo
from phase7.storage import Medallion
from streaming.message import normalize_article


def verify(timeout):
    client, db = mongo()
    try:
        store = GoldStore(db)
        store.initialize()
        storage = Medallion()
        stamp = datetime.now(timezone.utc) - timedelta(seconds=3)
        run = uuid4().hex
        article = dict(source="vnexpress", title="Xe tải tông xe máy tại Hà Nội, một người tử vong",
            link=f"https://vnexpress.net/phase7-integration-{run}.html", pub_date=stamp.isoformat(),
            description="Vụ tai nạn giao thông xảy ra tại Hà Nội. Một người tử vong tại hiện trường.",
            content="Một xe tải va chạm với xe máy tại Hà Nội, khiến một người tử vong tại chỗ.")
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
        window = BatchWindow.incremental(stamp + timedelta(seconds=1))
        batch_revision = run_window(store, storage, window, enrich=False)
        assert batch_revision > stream_revision
        assert run_window(store, storage, window, enrich=False) == batch_revision
        assert db.catalog.count_documents({"_id": key}) == 1
        assert db.catalog.find_one({"_id": key})["duplicate_status"] != "unchecked"
        return {"article_key": key, "stream_revision": stream_revision,
                "batch_revision": batch_revision, "stream_seconds": round(stream_seconds, 3)}
    finally:
        client.close()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--isolated", action="store_true", required=True,
                        help="Confirm this test stack is isolated from production.")
    print(json.dumps(verify(parser.parse_args().timeout)))
