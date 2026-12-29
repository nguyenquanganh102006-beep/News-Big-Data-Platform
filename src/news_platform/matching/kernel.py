"""Propose event changes directly from the revision-fenced MongoDB snapshot."""

from datetime import date, datetime, timezone
import json

from news_platform.common import gold
from news_platform.common.metrics import observe_stages
from news_platform.common.telemetry import stage
from .snapshot import SnapshotRepository


TABLES = {
    "articles": ("articles", "article_key"),
    "events": ("accident_events", "event_id"),
    "links": ("event_articles", "article_key"),
    "reviews": ("match_reviews", "article_key"),
}
TIMESTAMPS = {"created_at", "updated_at", "assigned_at", "ingested_at"}
METADATA = {"_id", "revision"} | TIMESTAMPS
LOCATION = ("country", "region", "city", "road", "incident_date", "country_method")


def portable(value):
    if isinstance(value, datetime):
        return (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        ).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: portable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [portable(item) for item in value]
    return value


def public(row):
    return {key: value for key, value in portable(row).items() if key not in METADATA}


def _enrich(rows):
    """Materialize fields represented by the existing A2 evidence and link schema."""
    languages = {}
    for article in rows["articles"].values():
        evidence = json.loads(article["extraction_payload"])
        for field in (*LOCATION, "language", "publisher_country"):
            article[field] = evidence.get(field)
    for link in rows["links"].values():
        language = rows["articles"][link["article_key"]].get("language")
        if language:
            languages.setdefault(link["event_id"], set()).add(language)
    for event in rows["events"].values():
        evidence = json.loads(event["aggregation_evidence"])
        for field in LOCATION[:-1]:
            choices = [
                item
                for item in evidence.get(field, [])
                if item.get("selected")
                and not item.get("source_conflict")
                and item.get("value") is not None
            ]
            selected = choices[0] if len({item["value"] for item in choices}) == 1 else {}
            event[field] = selected.get("value")
            if field == "country":
                event["country_method"] = selected.get("country_method")
        event["languages"] = " | ".join(sorted(languages.get(event["event_id"], ())))


def propose_gold(snapshot, silver, hours, *, settings=None, reconcile=False, revisit=False):
    """Return A2 mutations and retain the source snapshot for revision fencing."""
    if silver.is_empty():
        return {}, {}
    with stage("matching_preparation") as metrics:
        metrics["rows"] = sum(len(snapshot.get(name, ())) for name in TABLES)
        repo = SnapshotRepository(snapshot)
    with stage("matching_apply"), observe_stages(stage):
        gold.apply_snapshot(
            repo, silver, hours, settings or {}, reconcile=reconcile, revisit=revisit
        )
    with stage("matching_diff"):
        rows = portable(repo.rows)
        _enrich(rows)
        upserts, deletes = {}, {}
        for name, current in rows.items():
            previous = {row["_id"]: public(row) for row in snapshot.get(name, ())}
            upserts[name] = [
                dict(row, _id=key)
                for key, row in current.items()
                if public(row) != previous.get(key)
            ]
            deletes[name] = sorted(previous.keys() - current.keys())
        return upserts, deletes
