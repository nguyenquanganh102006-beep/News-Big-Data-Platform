"""Publish verified accident-body updates through Bronze, Batch and MongoDB Gold."""

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import date
import json
import sqlite3

from news_platform.batch.schedule import DAY, backfill
from news_platform.common.config import atomic_json
from news_platform.database.gold import GoldStore
from news_platform.matching.locking import writer_lock
from news_platform.preprocessing.history_urls import invalid_history_url
from news_platform.preprocessing.rss_generic import parse_rss_date
from news_platform.storage.medallion import Medallion, digest, json_bytes
from news_platform.streaming.relay import mongo, normalized_bronze
from scripts.maintenance.crawl_accident_bodies import (
    BODY_FIELDS,
    HOME,
    SCOPE,
    export,
    exported_article,
    now,
    promote_summaries,
)


def updates(records, database):
    """Recheck eligibility and identity against the current catalog before publication."""
    by_key = {}
    for value in records:
        old = value["article"]
        if old["accident_label"] != "accident" or old.get("is_duplicate"):
            raise ValueError("Body update outside requested accident scope")
        row = exported_article(old, value["result"])
        if row["article_key"] != old["article_key"] and (
            not value["result"].get("recovered_article_url")
            or invalid_history_url(old["link"]) != "non_article_resource"
        ):
            raise ValueError("Unverified article identity change")
        if not invalid_history_url(row["link"]):
            by_key[row["article_key"]] = row
    groups = defaultdict(list)
    for item in database.catalog.find({**SCOPE, "_id": {"$in": list(by_key)}}, BODY_FIELDS):
        key = item["_id"]
        row = by_key[key]
        # Preserve the canonical date and never resurrect withdrawn photo or enclosure keys.
        stamp = parse_rss_date(item.get("pub_date") or item.get("published_at"))
        if stamp is None:
            raise ValueError(f"Missing catalog publication date: {key}")
        row["pub_date"] = stamp.isoformat()
        if normalized_bronze(row)["article_key"] != key:
            raise ValueError("Body identity differs from canonical key")
        if row["body_fetch_status"] != "ok" and item.get("content"):
            row["content"] = item["content"]
        if any(
            (item.get(f) or "") != (row.get(f) or "") for f in ("title", "description", "content")
        ):
            groups[stamp.date().isoformat()].append(row)
    return groups


def publish(records, store, storage, progress):
    """Keep affected days on disk until all MongoDB receipts exist, including after a crash."""
    groups = updates(records, store.db)
    previous = json.loads(progress.read_bytes()) if progress.exists() else {}
    if previous.get("database", store.db.name) != store.db.name:
        raise RuntimeError("Publication checkpoint belongs to another MongoDB database")
    days = set(previous.get("pending_days", []))
    receipts = previous.get("receipts", []) if days else []
    keys = set(previous.get("article_keys", [])) if days else set()
    keys.update(row["article_key"] for rows in groups.values() for row in rows)
    for key in groups:
        start = date.fromisoformat(key)
        days.update((start + n * DAY).isoformat() for n in range(4))

    def report(phase):
        atomic_json(
            progress,
            dict(
                database=store.db.name,
                phase=phase,
                pending_days=sorted(days),
                updated_articles=len(keys),
                article_keys=sorted(keys),
                receipts=receipts,
                updated_at=now(),
            ),
        )

    if not days:
        report("no_changes")
        return
    report("uploading")
    for day, rows in sorted(groups.items()):
        rows.sort(key=lambda row: row["article_key"])
        observation = f"history-v4/body/{day}/{digest(json_bytes(rows))}"
        storage.publish("bronze", day, observation, rows)
    for key in sorted(days):
        day = date.fromisoformat(key)
        receipts.extend(backfill(store, storage, day, day + DAY, enrich=False))
        days.remove(key)
        report("matching")
    report("published")


def main():
    with writer_lock(HOME / "publisher"):
        with closing(sqlite3.connect(HOME / "queue.sqlite")) as db:
            promote_summaries(db)
            export(db)
            records = [
                json.loads(payload)
                for (payload,) in db.execute(
                    "SELECT r.payload FROM results r JOIN queue q USING(article_key) "
                    "WHERE q.status IN ('ok','summary_only','video_summary_only') ORDER BY r.id"
                )
            ]
        client, database = mongo()
        try:
            if database.head.find_one({"_id": "gold"}) is None:
                raise RuntimeError("MongoDB Gold is not initialized")
            publish(records, GoldStore(database), Medallion(), HOME / "publication.json")
        finally:
            client.close()


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    main()
