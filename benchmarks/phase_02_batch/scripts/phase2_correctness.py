"""Read-only, post-timing audit of a closed A2 benchmark replica."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path

import duckdb
import polars as pl

from config.extractors import EXTRACT_SCHEMA
from preprocessors.content_dedup import RESULT_COLUMNS
from scripts.phase02_metrics import digest


def _logical(value, members):
    if isinstance(value, datetime):
        return (value.astimezone(timezone.utc) if value.tzinfo else value).isoformat()
    if isinstance(value, list):
        return [_logical(v, members) for v in value]
    if isinstance(value, dict):
        return {k: members.get(v, v) if k == "event_id" else _logical(v, members)
                for k, v in value.items()}
    return value


def _table(db, sql):
    cursor = db.execute(sql)
    columns = [(c[0], str(c[1]) == "JSON") for c in cursor.description]
    return [{name: json.loads(value) if is_json and value is not None else value
             for (name, is_json), value in zip(columns, row)} for row in cursor.fetchall()]


def _gold(db):
    # Keep every business column, including score evidence and unknown casualty
    # values. Drop only generated review identifiers and write timestamps.
    articles = _table(db, "SELECT * EXCLUDE (ingested_at) FROM canonical_articles")
    events = _table(db, "SELECT * EXCLUDE (created_at, updated_at) FROM canonical_events")
    links = _table(db, "SELECT * EXCLUDE (assigned_at) FROM canonical_event_articles")
    reviews = _table(db, "SELECT * EXCLUDE (review_id, created_at) FROM canonical_match_reviews")
    groups = defaultdict(list)
    for row in links:
        groups[row["event_id"]].append(row["article_key"])
    members = {key: sorted(keys) for key, keys in groups.items()}
    assigned = {row["article_key"] for row in links}
    pending = [row["article_key"] for row in reviews if row["status"] == "pending"]
    keys = {row["article_key"] for row in articles}
    checks = {
        "assignments": not assigned.intersection(pending) and assigned.union(pending) == keys
                       and len(links) + len(pending) == len(keys),
        "members": set(members) == {e["event_id"] for e in events} and all(
            len(members[e["event_id"]]) == e["article_count"]
            and e["anchor_article_key"] in members[e["event_id"]] for e in events),
    }
    counts = dict(gold_articles=len(keys), events=len(events), assigned=len(links),
                  pending_reviews=len(pending))
    for field in ("fatalities", "injuries"):
        known = [e["total_" + field] for e in events if e["total_" + field] is not None]
        counts[field] = sum(known) if known else None
        counts[field + "_unknown"] = len(events) - len(known)
    outputs = dict(articles=articles, events=events, assignments=links, reviews=reviews,
                   membership=members.values(), pending_reviews=pending)
    hashes = {name: digest(_logical(row, members) for row in rows) for name, rows in outputs.items()}
    return counts, checks, hashes, keys


def audit(settings):
    """Compare the entire returned dict with B0; require valid on both sides."""
    with duckdb.connect(str(settings["canonical"]), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        counts, checks, hashes, gold_keys = _gold(db)
    with duckdb.connect(str(settings["state"]), read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        state = _table(db, """SELECT p.*, r.fingerprint FROM processing_state p
                              JOIN raw_articles r USING(article_key)""")
        meta = dict(db.execute("SELECT key, value FROM runtime_meta").fetchall())
        counts["ingestion"] = dict(db.execute(
            "SELECT status, count(*) FROM kafka_messages GROUP BY status").fetchall())
        checks["journal_coverage"] = len(state) == db.execute(
            "SELECT count(*) FROM raw_articles").fetchone()[0] == db.execute(
            "SELECT count(*) FROM processing_state").fetchone()[0]
    hashes["journal"] = digest(_logical(r, {}) for r in state)
    hashes["revisions"] = digest([meta])
    counts["batch_dirty"] = sum(r["batch_dirty"] for r in state)
    counts["late"] = sum(r["late"] for r in state)
    checks["committed"] = (not counts["batch_dirty"] and not meta["reset_overlay"]
                           and meta["revision"] == meta["published_revision"]
                           == meta["batch_revision"] == meta["stream_revision"])
    journal = {r["article_key"]: (r["fingerprint"], r["label"], r["duplicate"], r["duplicate_of"])
               for r in state}
    files = sorted((Path(settings["silver"]) / "batch").glob("*.parquet"))
    if not files:
        raise FileNotFoundError("Missing Silver Batch output")
    frame = pl.concat([pl.read_parquet(p) for p in files], how="diagonal_relaxed")
    counts["silver_rows"] = frame.height
    counts["labels"] = dict(Counter(frame["accident_label"]))
    counts["retained_labels"] = dict(Counter(frame.filter(~pl.col("is_duplicate"))["accident_label"]))
    counts["duplicate_status"] = dict(Counter(frame["duplicate_status"]))
    counts["excluded_from_gold"] = frame.height - len(gold_keys)
    checks["silver_checkpoint"] = len(journal) == frame.height and journal == {
        k: (fp, label, dup, ref) for k, fp, label, dup, ref in frame.select(
            "article_key", "input_fingerprint", "accident_label", "is_duplicate",
            "duplicate_of_article_key").iter_rows()}
    checks["gold_selection"] = gold_keys == set(frame.filter(
        (pl.col("accident_label") == "accident") & ~pl.col("is_duplicate"))["article_key"])
    projections = {
        "filtering": ("accident_label", "filter_reason", "filter_evidence", "filter_version",
                      "review_override_applied"),
        "extraction": EXTRACT_SCHEMA,
        "dedup": RESULT_COLUMNS,
    }
    for name, fields in projections.items():
        hashes[name] = digest(frame.select("article_key", *fields).iter_rows(named=True))
    hashes["silver"] = digest(_logical(r, {}) for r in frame.iter_rows(named=True))
    return dict(counts=counts, checks=checks, valid=all(checks.values()), digests=hashes,
                sha256=digest([hashes])["sha256"])
