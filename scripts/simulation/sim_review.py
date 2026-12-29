"""Calibrate sim124 matching to the original revision 124 review share."""

from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
import json

from pymongo import MongoClient

from news_platform.database.gold import GoldStore
from scripts.simulation.sim_direct import TARGET, report
from scripts.simulation.sim_publish import URL

SCENARIO = "sim124-review-v1"


def target_reviews(total):
    return round(total * 5587 / 9708)


def plan(links, events, pending):
    if links.keys() & pending or Counter(links.values()) != events:
        raise ValueError("Inconsistent simulated memberships")
    needed = target_reviews(len(links) + len(pending)) - len(pending)
    # Article IDs are hashes. Their ordering is stable and independent of date.
    candidates = sorted(k for k, event in links.items() if events[event] == 1)
    if not 0 <= needed <= len(candidates):
        raise ValueError("Target cannot be reached with singleton events")
    return candidates[:needed]


def inspect(db):
    links = {r["_id"]: r["event_id"] for r in db.canonical_sim_links.find({}, {"event_id": 1})}
    events = {
        r["_id"]: r["article_count"] for r in db.canonical_sim_events.find({}, {"article_count": 1})
    }
    reviews = {r["_id"] for r in db.canonical_sim_reviews.find({"status": "pending"}, {"_id": 1})}
    articles = {
        r["_id"] for r in db.canonical_sim_articles.find({"simulation": "sim124"}, {"_id": 1})
    }
    if len(articles) != TARGET or links.keys() | reviews != articles:
        raise RuntimeError("Expected complete sim124 population")
    return links, events, reviews


def transfer(db, keys, previous):
    revision = previous + 1
    now = datetime.now(timezone.utc)

    def commit(session):
        if not db.head.update_one(
            {"_id": "merged", "revision": previous},
            {"$set": {"revision": revision, "committed_at": now, "review_scenario": SCENARIO}},
            session=session,
        ).matched_count:
            raise RuntimeError("Concurrent publication")

        def query(ids):
            return {"_id": {"$in": ids}, "simulation": "sim124"}

        links = {r["_id"]: r for r in db.canonical_sim_links.find(query(keys), session=session)}
        ids = [links[k]["event_id"] for k in keys]
        events = {r["_id"]: r for r in db.canonical_sim_events.find(query(ids), session=session)}
        reviews = []
        for article in db.canonical_sim_articles.find(query(keys), session=session):
            key = article["_id"]
            event = events[links[key]["event_id"]]
            if (
                event["article_count"] != 1
                or event["anchor_article_key"] != key
                or not URL.fullmatch(article["url"])
            ):
                raise ValueError("Not a standalone synthetic incident")
            reviews.append(
                dict(
                    _id=key,
                    article_key=key,
                    simulation="sim124",
                    scenario=SCENARIO,
                    review_id=sha256((SCENARIO + key).encode()).hexdigest(),
                    status="pending",
                    source_reference=key,
                    input_fingerprint=article["input_fingerprint"],
                    input_payload=article["extraction_payload"],
                    match_version=SCENARIO,
                    reasons='["ambiguous_or_insufficient_match"]',
                    decision_details=json.dumps(
                        {"simulation": SCENARIO, "reference_revision": 124}
                    ),
                    created_at=now.isoformat(),
                    revision=revision,
                    previous_link=links[key],
                    previous_event=event,
                )
            )
        if len(reviews) != len(keys):
            raise RuntimeError("Missing simulation article")
        db.canonical_sim_reviews.insert_many(reviews, session=session)
        for collection, group in ((db.canonical_sim_links, keys), (db.canonical_sim_events, ids)):
            if collection.delete_many(query(group), session=session).deleted_count != len(keys):
                raise RuntimeError("Unexpected delete count")

    GoldStore(db)._transaction(commit)
    return revision


def main():
    with MongoClient("mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2") as client:
        db = client.phase7_live
        revision = db.head.find_one({"_id": "merged"})["revision"]
        keys = plan(*inspect(db))
        print("Moving", len(keys), "synthetic articles to review", flush=True)
        for start in range(0, len(keys), 500):
            revision = transfer(db, keys[start : start + 500], revision)
            if start % 10000 == 0:
                print("Applied", min(start + 500, len(keys)), flush=True)
        links, events, pending = inspect(db)
        if plan(links, events, pending):
            raise RuntimeError("Target not reached")
        print(len(links), len(events), len(pending))
        report(db, TARGET, revision, True)


if __name__ == "__main__":
    main()
