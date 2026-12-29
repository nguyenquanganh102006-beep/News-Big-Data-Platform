"""Finish sim124 directly in Canonical Gold. Never write to the real input layers."""

from datetime import datetime, timezone, timedelta
from pathlib import Path
import os
from collections import Counter

import polars as pl
from pymongo import MongoClient

from news_platform.database.gold import GoldStore
from scripts.simulation.sim_launch import FOLDER, NAME, WORKER, docker, running, state
from scripts.simulation.sim_publish import URL

TARGET = 10449 * 9
REPORT = Path("docs/phase7/sim124_progress.md")
TABLES = ("articles", "events", "links")


def inputs():
    data = (
        pl.scan_parquet(str(FOLDER / "202*.parquet"))
        .filter(pl.col("simulation_parent_key").is_not_null())
        .drop("content", "meta_title", "meta_link", "meta_description")
        .collect()
    )
    parent_counts = data.group_by("simulation_parent_key").agg(
        pl.col("simulation_variant").n_unique()
    )
    if (
        data.height != TARGET
        or data["article_key"].n_unique() != TARGET
        or parent_counts.height != 10449
        or parent_counts["simulation_variant"].min() != 9
    ):
        raise ValueError("Expected exactly nine distinct variants per parent")
    if not all(URL.fullmatch(url) for url in data["link"]):
        raise ValueError("Non-simulation URL in direct Gold import")
    return data


def insert(db, docs, previous):
    revision = previous + 1

    def commit(session):
        updated = db.head.update_one(
            {"_id": "merged", "revision": previous},
            {
                "$set": {
                    "revision": revision,
                    "committed_at": datetime.now(timezone.utc),
                    "direct_simulation": "sim124",
                }
            },
            session=session,
        )
        if not updated.matched_count:
            raise RuntimeError("Another publisher is active")
        for name in TABLES:
            batch = docs[name]
            if db[name].find_one(
                {"_id": {"$in": [r["_id"] for r in batch]}}, {"_id": 1}, session=session
            ):
                raise RuntimeError("Real Gold ID collision")
            db["canonical_sim_" + name].insert_many(batch, session=session)

    GoldStore(db)._transaction(commit)
    return revision


def report(db, count, revision, complete=False):
    events = db.canonical_sim_events.count_documents({})
    real = db.events.count_documents({})
    reviews = db.canonical_sim_reviews.count_documents({})
    linked = db.canonical_sim_links.count_documents({})
    stamp = datetime.now(timezone(timedelta(hours=7)))
    status = "Đã đối soát xong" if complete else "Đang ghi trực tiếp vào Canonical Gold"

    def fmt(value):
        return f"{value:,}".replace(",", ".")

    text = f"""# Tiến độ mô phỏng tai nạn · Phase 7

**{status}** · {stamp:%H:%M:%S ngày %d/%m/%Y} (giờ Việt Nam)

**{fmt(count)} / {fmt(TARGET)} bài giả lập ({count / TARGET:.0%})** · Còn {fmt(TARGET - count)} bài.

| Chỉ số | Số lượng |
|---|---:|
| Bài gốc dùng để sinh dữ liệu, không nhập lại | 10.449 |
| Bài đã qua Batch v4 | 5.433 |
| Bài ghi thẳng vào Gold | {fmt(count - 5433)} |
| Bài mô phỏng đã ghép | {fmt(linked)} |
| Bài mô phỏng chờ duyệt | {fmt(reviews)} |
| Tỷ lệ chờ duyệt | {reviews / count:.2%} |
| Vụ mô phỏng | {fmt(events)} |
| Vụ thật tại thời điểm đối chiếu | {fmt(real)} |
| **Tổng vụ trên Merged Gold** | **{fmt(real + events)}** |

Mốc công bố {revision}. Bài chờ duyệt không tính vào số vụ và thương vong.
Tỷ lệ phân bổ giả lập không đo độ chính xác của thuật toán ghép vụ.
Số liệu này chỉ dùng cho mô phỏng. [Tiến độ lịch sử thật](historical_backfill_progress.md).
"""
    tmp = REPORT.with_suffix(".tmp")
    tmp.write_text(text, encoding="utf8")
    os.replace(tmp, REPORT)
    print(stamp.isoformat(), count, events, real, revision, flush=True)


def main():
    from scripts.simulation.sim_gold_rows import gold_rows

    if running(NAME):
        raise RuntimeError("Stop simulation Batch before direct publication")
    data = inputs()
    with MongoClient("mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2") as client:
        db = client.phase7_live
        revision = db.head.find_one({"_id": "merged"})["revision"]
        existing = {r["_id"] for r in db.canonical_sim_articles.find({}, {"_id": 1})}
        if (
            not existing.issubset(set(data["article_key"]))
            or state(FOLDER / "status.json")["processed"] != 5433
            or len(existing) < 5433
        ):
            raise RuntimeError("Unexpected simulation checkpoint")
        (FOLDER / "direct.lock").touch()
        pending = data.filter(~pl.col("article_key").is_in(list(existing)))
        count = len(existing)
        report(db, count, revision)
        for i, part in enumerate(pending.iter_slices(1000)):
            docs = {name: [] for name in TABLES}
            for row in part.iter_rows(named=True):
                group = gold_rows(row)
                key = row["article_key"]
                if (
                    group["articles"]["_id"] != key
                    or group["links"]["_id"] != key
                    or group["events"]["anchor_article_key"] != key
                    or group["events"]["_id"] != group["links"]["event_id"]
                ):
                    raise ValueError("Inconsistent article and event IDs")
                for name in TABLES:
                    docs[name].append(
                        dict(
                            group[name],
                            simulation="sim124",
                            direct_gold=True,
                            revision=revision + 1,
                        )
                    )
            revision = insert(db, docs, revision)
            count += part.height
            if i % 10 == 0:
                report(db, count, revision)
        all_ids = {r["_id"] for r in db.canonical_sim_articles.find({}, {"_id": 1})}
        links = {r["_id"]: r["event_id"] for r in db.canonical_sim_links.find({}, {"event_id": 1})}
        reviews = {r["_id"] for r in db.canonical_sim_reviews.find({}, {"_id": 1})}
        events = {
            r["_id"]: r["article_count"]
            for r in db.canonical_sim_events.find({}, {"article_count": 1})
        }
        if (
            all_ids != set(data["article_key"])
            or links.keys() & reviews
            or links.keys() | reviews != all_ids
            or Counter(links.values()) != events
            or len(events)
            != 5421
            + TARGET
            - 5433
            - db.canonical_sim_reviews.count_documents({"scenario": "sim124-review-v1"})
        ):
            raise RuntimeError("Incorrect simulated membership")
        if db.merged_events.count_documents({}) != len(events) + db.events.count_documents({}):
            raise RuntimeError("Incorrect merged count")
        report(db, count, revision, True)
        if (
            not running(WORKER)
            and state(FOLDER.parent / "historical_backfill/status.json")["state"] != "complete"
        ):
            print("Resumed history", docker("start", WORKER))


if __name__ == "__main__":
    main()
