"""Read Canonical and published Merged collections from MongoDB at a single revision."""

import os
from datetime import timedelta
import pandas as pd
import streamlit as st

from news_platform.dashboard.data import review_category


@st.cache_resource
def client():
    from pymongo import MongoClient

    return MongoClient(
        os.getenv(
            "PHASE7_DASHBOARD_MONGO_URI",
            os.getenv(
                "PHASE7_MONGO_URI", "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2"
            ),
        ),
        serverSelectionTimeoutMS=3500,
        socketTimeoutMS=90000,
    )


def database():
    return client()[os.getenv("PHASE7_MONGO_DB", os.getenv("PHASE7_GOLD_DB", "phase7_live"))]


def revisions(session=None):
    heads = {
        r["_id"]: r["revision"]
        for r in database().head.find(
            {"_id": {"$in": ["gold", "merged"]}}, {"revision": 1}, session=session
        )
    }
    if "gold" not in heads:
        raise RuntimeError("Gold is not initialized")
    return heads["gold"], heads.get("merged", 0)


@st.cache_data(max_entries=4, show_spinner=False)
def provisional_today(gold_revision, today):
    """Read today's events whose current version is still from Streaming."""
    columns = (
        "event_id country province region languages vehicles_involved "
        "total_fatalities total_injuries first_published_at revision"
    ).split()
    db = database()
    with db.client.start_session(snapshot=True) as session:
        events = pd.DataFrame.from_records(
            db.events.find(
                {
                    "first_published_at": {
                        "$gte": (today - timedelta(days=1)).isoformat(),
                        "$lt": (today + timedelta(days=2)).isoformat(),
                    }
                },
                dict.fromkeys(columns, 1) | {"_id": 0},
                session=session,
            ),
            columns=columns,
        )
        dates = pd.to_datetime(
            events.first_published_at, format="ISO8601", utc=True, errors="coerce"
        )
        events = events.loc[dates.dt.tz_convert("Asia/Ho_Chi_Minh").dt.date.eq(today)]
        revision_ids = {int(value) for value in events.revision.dropna() if value <= gold_revision}
        revisions_from_stream = (
            {
                row["_id"]
                for row in db.revisions.find(
                    {"source": "stream", "_id": {"$in": list(revision_ids)}},
                    {"_id": 1},
                    session=session,
                )
            }
            if revision_ids
            else set()
        )
    events = events.loc[events.revision.isin(revisions_from_stream)].copy()
    events["locality_label"] = events.province.replace("", None).fillna(events.region)
    return events.drop_duplicates("event_id")


@st.cache_resource(max_entries=5, show_spinner=False)
def snapshot(revision, kind="Merged", detail="all"):
    """Return shared read-only frames. The renderer copies before filtering/editing."""
    if kind not in ("Canonical", "Merged"):
        raise ValueError("Unknown Gold view")
    db = database()
    prefix = "merged_" if kind == "Merged" else ""
    with db.client.start_session(snapshot=True) as session:
        actual = revisions(session)
        if kind == "Merged" and not actual[1]:
            raise RuntimeError("Merged Gold has not been published")

        def read(table, fields):
            columns = fields.split()
            rows = db[prefix + table].find(
                {}, dict.fromkeys(columns, 1) | {"_id": 0}, session=session
            )
            return pd.DataFrame.from_records(rows, columns=columns)

        events = read(
            "events",
            "event_id anchor_article_key country province region incident_date "
            "languages vehicles_involved total_fatalities total_injuries first_published_at "
            "last_published_at article_count",
        )
        links = read("links", "event_id article_key") if detail in ("all", "list") else None
        articles = (
            read(
                "articles",
                "article_key title source language country country_method publisher_country "
                "region province url published_at fatalities injuries",
            )
            if detail in ("all", "list", "reviews")
            else None
        )
        reviews = read("reviews", "article_key reasons") if detail in ("all", "reviews") else None
    for field in ("first_published_at", "last_published_at"):
        events[field] = pd.to_datetime(events[field], format="ISO8601", utc=True, errors="coerce")
    events = events.sort_values("first_published_at", ascending=False, ignore_index=True)
    events["locality_label"] = (
        events.province.replace(["", "Chưa rõ"], None)
        .fillna(events.region.replace("", None))
        .fillna("Chưa rõ")
    )
    events["area_label"] = events["locality_label"]
    if articles is not None:
        articles.loc[
            articles.url.astype("string").str.startswith("https://simulation.invalid/", na=False),
            "url",
        ] = None
    if reviews is not None:
        reviews = reviews.merge(
            articles[["article_key", "title", "source", "language", "url"]],
            on="article_key",
            how="left",
        )
        reviews["review_category"] = reviews.reasons.map(review_category)
    return dict(
        kind=kind,
        events=events,
        articles=articles,
        links=links,
        reviews=reviews,
        revision=actual,
    )


@st.cache_data(max_entries=2, show_spinner=False)
def pipeline_counts(gold_revision):
    db = database()
    with db.client.start_session(snapshot=True) as session:
        if revisions(session)[0] != gold_revision:
            raise RuntimeError("Gold changed since loading the event list")
        bins = list(
            db.catalog.aggregate(
                [
                    {
                        "$group": {
                            "_id": {"label": "$accident_label", "duplicate": "$is_duplicate"},
                            "n": {"$sum": 1},
                        }
                    }
                ],
                session=session,
                hint={"is_duplicate": 1, "accident_label": 1},
            )
        )
    labels = {}
    total = 0
    for row in bins:
        total += row["n"]
        if not row["_id"].get("duplicate"):
            label = row["_id"].get("label") or "unclassified"
            labels[label] = labels.get(label, 0) + row["n"]
    retained = sum(labels.values())
    return dict(
        silver={"records": total},
        content_dedup={"input": total, "duplicates": total - retained, "retained": retained},
        filter={"records": retained, **labels},
        extraction={"input_matching": labels.get("accident", 0)},
    )


def counts(data):
    result = pipeline_counts(data["revision"][0])
    result["gold"] = dict(
        articles=len(data["articles"]),
        events=len(data["events"]),
        event_articles=len(data["links"]),
        pending_reviews=len(data["reviews"]),
    )
    return result


def uncertain(gold_revision):
    fields = ["title", "source", "filter_reason", "link"]
    db = database()
    with db.client.start_session(snapshot=True) as session:
        if revisions(session)[0] != gold_revision:
            raise RuntimeError("Gold changed since loading the event list")
        rows = db.catalog.find(
            {"accident_label": "uncertain"}, dict.fromkeys(fields, 1) | {"_id": 0}, session=session
        ).limit(500)
        return pd.DataFrame.from_records(rows, columns=fields)
