"""Revision-fenced candidate closure for one prepared streaming observation.

Only new keys may use the narrow L2 read. Replacing/removing an existing
article can invalidate an anchor and rematch members outside the new window.
Such updates deliberately load all four matching collections.
"""

from collections import defaultdict
from datetime import timedelta

from bson import BSON

from news_platform.matching.adapter import prepare_article
from news_platform.database.gold import RevisionConflict, TABLES
from news_platform.common.telemetry import ENABLED, stage


def no_match_needed(snapshot, prepared):
    """A2 changes no matching rows for a non-accident with no prior assignment."""
    silver = prepared.silver
    if silver is None or silver.height != 1:
        return False
    return silver["accident_label"].item() != "accident" and not any(
        snapshot[name] for name in ("articles", "links", "reviews", "events")
    )


def _candidates(db, session, rows, incoming):
    # This is a superset before A2's unchanged location and profile checks.
    # portable() serializes UTC with a fixed +00:00 suffix, with either zero
    # or six fractional digits. In binary order '+' precedes '.', exactly as
    # whole seconds precede their positive fractions.
    at = incoming["published_at"]
    query = {
        "province": incoming["province"],
        "anchor_published_at": {
            "$gte": (at - timedelta(hours=4)).isoformat(),
            "$lte": at.isoformat(),
        },
    }
    rows["events"] = list(db.events.find(query, session=session))
    if not rows["events"]:
        return
    ids = [event["_id"] for event in rows["events"]]
    rows["links"] = list(db.links.find({"event_id": {"$in": ids}}, session=session))
    members = defaultdict(set)
    for link in rows["links"]:
        members[link["event_id"]].add(link["_id"])
    # Aggregation uses all members, even those not eligible for scoring.
    for event in rows["events"]:
        keys = members[event["_id"]]
        if len(keys) != event["article_count"] or event["anchor_article_key"] not in keys:
            raise ValueError("Incomplete event membership in streaming snapshot")
    keys = [link["_id"] for link in rows["links"]]
    rows["articles"] = list(db.articles.find({"_id": {"$in": keys}}, session=session))
    if {doc["_id"] for doc in rows["articles"]} != set(keys):
        raise ValueError("Missing event member in streaming snapshot")


def stream_snapshot(store, key, prepared):
    """Read the catalog fence and all dependencies in one MongoDB snapshot."""
    if prepared.silver is not None and (
        prepared.silver.height != 1 or prepared.silver["article_key"].item() != key
    ):
        raise ValueError("Expected one prepared Silver row for this article")
    db = store.db

    def read(session):
        head = db.head.find_one({"_id": "gold"}, session=session)
        if head is None:
            raise RuntimeError("GoldStore has not been initialized")
        rows = {name: [] for name in TABLES}
        previous = db.catalog.find_one({"_id": key}, session=session)
        if prepared.previous != previous:
            raise RevisionConflict("Catalog changed since feature preparation")
        if previous is not None:
            rows["catalog"].append(previous)
        rows["extracted"] = list(db.extracted.find({"_id": key}, session=session))
        if prepared.silver is None:
            return head["revision"], rows, "unchanged"
        existing = db.articles.find_one({"_id": key}, session=session)
        if existing is not None:
            rows["articles"] = [existing, *db.articles.find({"_id": {"$ne": key}}, session=session)]
            for name in ("events", "links", "reviews"):
                rows[name] = list(db[name].find({}, session=session))
            return head["revision"], rows, "fallback"
        if (
            db.links.find_one({"_id": key}, session=session) is not None
            or db.reviews.find_one({"_id": key}, session=session) is not None
        ):
            raise ValueError("Assignment without article in Gold")
        if no_match_needed(rows, prepared):
            return head["revision"], rows, "ordinary"
        incoming = prepare_article(prepared.silver.row(0, named=True), key)
        if not incoming["reasons"]:
            _candidates(db, session, rows, incoming)
        return head["revision"], rows, "candidate"

    with stage("gold_snapshot") as metrics:
        revision, rows, scope = store._transaction(read)
        metrics["documents"] = sum(map(len, rows.values()))
        metrics["scope_" + scope] = 1
    if ENABLED:
        with stage("snapshot_accounting") as accounting:
            accounting["bson_bytes"] = sum(
                len(BSON.encode(row)) for records in rows.values() for row in records
            )
    return revision, rows
