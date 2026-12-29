"""Replay the isolated stack's dated Bronze manifests in a disposable Gold database."""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import json
from uuid import uuid4

from news_platform.database.gold import GoldStore
from news_platform.streaming.relay import mongo
from news_platform.batch.schedule import backfill
from news_platform.storage.medallion import Medallion, WebHDFS, digest, json_bytes


class FrozenArchive:
    def __init__(self, source, output):
        self.days = defaultdict(list)
        self.rows = source.rows
        self.publish = output.publish
        for path, manifest in source.manifests("bronze"):
            day = path.split("/")[1]
            date.fromisoformat(day)
            self.days[day].append((path, manifest))

    def manifests(self, layer, day):
        assert layer == "bronze"
        return self.days.get(day, ())


def summary(db):
    result = {}
    for table, fields in {
        "catalog": ["accident_label", "input_fingerprint"],
        "articles": ["input_fingerprint"],
        "links": ["event_id"],
        "events": ["anchor_article_key", "article_count", "total_fatalities", "total_injuries"],
        "reviews": ["status"],
    }.items():
        docs = list(db[table].find({}, {k: 1 for k in fields}).sort("_id", 1))
        result[table] = {"count": len(docs), "sha256": digest(json_bytes(docs))}
    return result


def seed_features(origin, store):
    """Replay immutable Silver evidence, never copy Gold decisions or memberships."""
    references = list(origin.catalog.find({}, {"silver_manifest": 1}))

    def read(ref):
        path = ref["silver_manifest"]
        if not path.startswith("silver/stream/") or not path.endswith(".manifest.json"):
            raise ValueError("Invalid stream manifest reference")
        storage = Medallion()
        manifest = json.loads(storage.hdfs.read(path))
        if manifest["path"] != path.removesuffix(".manifest.json") + ".orc":
            raise ValueError("Unexpected Silver ORC path")
        from news_platform.storage.medallion import silver_member

        row = silver_member(storage.rows(manifest), ref["_id"])
        if row["article_key"] != ref["_id"]:
            raise ValueError("Silver key does not match index")
        return dict(row, _id=ref["_id"])

    with ThreadPoolExecutor(max_workers=4) as pool:
        rows = list(pool.map(read, references))
    if rows:
        store.db.catalog.insert_many(rows)
    return sum(bool(row.get("body_fetch_status")) for row in rows)


def verify():
    client, origin = mongo()
    name = "phase7_rebuild_" + uuid4().hex
    try:
        source = Medallion()
        if origin.name != "phase7_gold" or source.hdfs.root != "/a2":
            raise RuntimeError("Requires isolated Phase 7 development storage")
        baseline = origin.head.find_one({"_id": "gold"})["revision"]
        archive = FrozenArchive(source, Medallion(WebHDFS(root="/a2/rebuild/" + name)))
        store = GoldStore(client[name])
        store.initialize()
        enriched = seed_features(origin, store)

        def replay():
            receipts = []
            for day in sorted(archive.days):
                start = date.fromisoformat(day)
                receipts.extend(
                    backfill(store, archive, start, start + timedelta(days=1), enrich=False)
                )
            return receipts

        first = replay()
        if store.db.catalog.count_documents({"revision": {"$exists": False}}):
            raise RuntimeError("Not all indexed Silver keys were processed from Bronze")
        rebuilt = summary(store.db)
        if first != replay() or rebuilt != summary(store.db) or len(first) != len(archive.days):
            raise RuntimeError("Non-idempotent replay")
        original = summary(origin)
        if origin.head.find_one({"_id": "gold"})["revision"] != baseline:
            raise RuntimeError("Source changed during comparison")
        return dict(
            revision=baseline,
            output_namespace=name,
            days=len(first),
            enriched=enriched,
            manifests=sum(map(len, archive.days.values())),
            replay_equal=True,
            rebuilt=rebuilt,
            original=original,
            equal=rebuilt == original,
        )
    finally:
        client.drop_database(name)
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated", action="store_true", required=True)
    parser.parse_args()
    result = verify()
    print(json.dumps(result))
    if not result["equal"]:
        raise SystemExit(1)
