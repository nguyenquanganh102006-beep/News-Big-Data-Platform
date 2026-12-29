"""Publish confirmed simulation-only Gold groups, never simulation Bronze or Silver."""

from datetime import datetime, timezone
import re
import sys
import time

from pymongo import MongoClient, ReplaceOne
from news_platform.database.gold import GoldStore, read_outbox
from scripts.simulation.sim_launch import FOLDER, state

TABLES = ("events", "articles", "links", "reviews")
URL = re.compile(r"https://simulation\.invalid/phase7-v1/[0-9a-f]{64}/0[1-9]")


def initialize(db):
    if db.name != "phase7_live":
        raise ValueError("Expected live database")
    existing = {c["name"]: c for c in db.list_collections()}
    for name in TABLES:
        extra = "canonical_sim_" + name
        db[extra].create_index("event_id" if name == "links" else "revision")
        view = "merged_" + name
        pipeline = [{"$unionWith": {"coll": extra}}]
        if view not in existing:
            db.create_collection(view, viewOn=name, pipeline=pipeline)
        elif (
            existing[view]["options"].get("viewOn") != name
            or existing[view]["options"].get("pipeline") != pipeline
        ):
            raise RuntimeError("Unexpected view " + view)


def groups(events, links, articles, reviews):
    """Keep complete groups only. A mixed group is already represented by live news."""
    fake = {a["_id"] for a in articles if URL.fullmatch(a.get("url") or "")}
    by_event = {}
    for link in links:
        by_event.setdefault(link["event_id"], set()).add(link["_id"])
    selected = set()
    for event in events:
        keys = by_event.get(event["_id"], set())
        if len(keys) != event["article_count"] or event["anchor_article_key"] not in keys:
            raise RuntimeError("Inconsistent simulated membership")
        if keys <= fake:
            selected.add(event["_id"])
    retained = [r for r in links if r["event_id"] in selected]
    pending = [r for r in reviews if r["_id"] in fake]
    ids = {r["_id"] for r in retained + pending}
    if len(ids) != len(retained) + len(pending):
        raise RuntimeError("Overlapping membership and review")
    return dict(
        events=[r for r in events if r["_id"] in selected],
        links=retained,
        articles=[r for r in articles if r["_id"] in ids],
        reviews=pending,
    )


def sync(client, confirmed):
    db, source = client.phase7_live, client.phase7_sim124
    previous = (db.head.find_one({"_id": "merged"}) or {}).get("revision", 0)
    if previous >= confirmed:
        return previous
    event_ids, keys = set(), set()
    for revision in range(previous + 1, confirmed + 1):
        change = read_outbox(source, source.revisions.find_one({"_id": revision}))
        if change["source"] != "batch":
            raise RuntimeError("Only canonical Batch output is eligible")
        for name in TABLES:
            target = event_ids if name == "events" else keys
            target.update(change["deletes"].get(name, []))
            target.update(r["_id"] for r in change["upserts"].get(name, []))
        for item in change.get("membership_changes", []):
            event_ids.update(v for v in (item["before"], item["after"]) if v)
    with client.start_session(snapshot=True) as session:
        if source.head.find_one({"_id": "gold"}, session=session)["revision"] != confirmed:
            return previous

        def rows(name, values, field="_id"):
            return list(source[name].find({field: {"$in": list(values)}}, session=session))

        links = rows("links", event_ids, "event_id")
        keys.update(r["_id"] for r in links)
        keys.update(
            r["_id"]
            for r in db.canonical_sim_links.find(
                {"event_id": {"$in": list(event_ids)}}, {"_id": 1}, session=session
            )
        )
        data = groups(
            rows("events", event_ids), links, rows("articles", keys), rows("reviews", keys)
        )

    def commit(session):
        head = db.head.find_one({"_id": "merged"}, session=session)
        if (head or {}).get("revision", 0) != previous:
            raise RuntimeError("Concurrent publisher")
        for name, docs in data.items():
            collection = db["canonical_sim_" + name]
            ids = {r["_id"] for r in docs}
            if db[name].find_one({"_id": {"$in": list(ids)}}, {"_id": 1}, session=session):
                raise RuntimeError("Gold ID collision")
            stale = (event_ids if name == "events" else keys) - ids
            if stale:
                collection.delete_many({"_id": {"$in": list(stale)}}, session=session)
            if docs:
                collection.bulk_write(
                    [
                        ReplaceOne({"_id": r["_id"]}, dict(r, simulation="sim124"), upsert=True)
                        for r in docs
                    ],
                    session=session,
                )
        db.head.replace_one(
            {"_id": "merged"},
            dict(_id="merged", revision=confirmed, committed_at=datetime.now(timezone.utc)),
            upsert=True,
            session=session,
        )

    GoldStore(db)._transaction(commit)
    print("Published through", confirmed, "changed groups", len(data["events"]), flush=True)
    return confirmed


def main():
    with MongoClient(
        "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2",
        serverSelectionTimeoutMS=5000,
    ) as client:
        initialize(client.phase7_live)
        while True:
            job = state(FOLDER / "status.json")
            confirmed = max((r["revision"] for r in job["completed"].values()), default=0)
            published = sync(client, confirmed)
            if "--once" in sys.argv or (job["state"] == "complete" and published == confirmed):
                return
            time.sleep(10)


if __name__ == "__main__":
    main()
