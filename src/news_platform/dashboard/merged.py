"""Read Merged Gold for the original event dashboard without modifying DuckDB snapshots."""

import json
import os
import pandas as pd
import streamlit as st

from news_platform.dashboard.data import review_category


@st.cache_resource
def client():
    from pymongo import MongoClient

    return MongoClient(
        os.getenv(
            "PHASE7_DASHBOARD_MONGO_URI",
            "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2",
        ),
        serverSelectionTimeoutMS=3500,
        socketTimeoutMS=90000,
    )


def revisions(session=None):
    heads = {
        r["_id"]: r["revision"]
        for r in client().phase7_live.head.find(
            {"_id": {"$in": ["gold", "merged"]}}, {"revision": 1}, session=session
        )
    }
    return heads["gold"], heads["merged"]


@st.cache_resource(max_entries=1, show_spinner=False)
def snapshot(revision):
    """Return shared read-only frames. The renderer copies before filtering/editing."""
    db = client().phase7_live
    with db.client.start_session(snapshot=True) as session:
        actual = revisions(session)

        def read(table, fields):
            columns = fields.split()
            rows = db["merged_" + table].find(
                {}, dict.fromkeys(columns, 1) | {"_id": 0}, session=session
            )
            return pd.DataFrame.from_records(rows, columns=columns)

        events = read(
            "events",
            "event_id anchor_article_key country province region incident_date "
            "languages vehicles_involved total_fatalities total_injuries first_published_at "
            "last_published_at article_count",
        )
        links = read("links", "event_id article_key")
        articles = read(
            "articles",
            "article_key title source language country country_method publisher_country "
            "region province url published_at fatalities injuries",
        )
        reviews = read("reviews", "article_key reasons")
    for field in ("first_published_at", "last_published_at"):
        events[field] = pd.to_datetime(events[field], format="ISO8601", utc=True, errors="coerce")
    events = events.sort_values("first_published_at", ascending=False, ignore_index=True)
    events["locality_label"] = (
        events.province.replace(["", "Chưa rõ"], None)
        .fillna(events.region.replace("", None))
        .fillna("Chưa rõ")
    )
    events["area_label"] = events["locality_label"]
    articles.loc[articles.url.str.startswith("https://simulation.invalid/", na=False), "url"] = None
    reviews = reviews.merge(
        articles[["article_key", "title", "source", "language", "url"]],
        on="article_key",
        how="left",
    )
    reviews["review_category"] = reviews.reasons.map(review_category)
    return dict(
        kind="Merged",
        events=events,
        articles=articles,
        links=links,
        reviews=reviews,
        revision=actual,
    )


def counts(data, folder):
    result = {}
    path = folder / "historical_backfill/status.json"
    if path.exists():
        job = json.loads(path.read_bytes())
        if job.get("revision") == data["revision"][0] and job.get("metrics"):
            m = job["metrics"]
            result.update(
                silver={"records": m["silver"]},
                content_dedup={
                    "input": m["silver"],
                    "duplicates": m["duplicates"],
                    "retained": m["retained"],
                },
                filter={"records": m["retained"], **m["labels"]},
                extraction={"input_matching": m["labels"]["accident"]},
            )
    result["gold"] = dict(
        articles=len(data["articles"]),
        events=len(data["events"]),
        event_articles=len(data["links"]),
        pending_reviews=len(data["reviews"]),
    )
    return result


def uncertain():
    fields = ["title", "source", "filter_reason", "link"]
    rows = (
        client()
        .phase7_live.catalog.find(
            {"accident_label": "uncertain"}, dict.fromkeys(fields, 1) | {"_id": 0}
        )
        .limit(500)
    )
    return pd.DataFrame.from_records(rows, columns=fields)
