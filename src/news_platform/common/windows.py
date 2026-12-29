"""Bounded Silver processing. The journal owns the normalized Bronze index."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl

from news_platform.common.local_files import write_orc_atomic
from news_platform.common.local_orc import read_frame
from news_platform.preprocessing.content_dedup import RESULT_COLUMNS
from news_platform.preprocessing.history_dedup import history_duplicates

from .config import BATCH_HOURS, STREAM_HOURS
from .gold import apply_gold
from .metrics import stage
from .processing import process_rows


def silver_rows(runtime, start, end, branch, *, context=None):
    db = runtime.state.db
    stream = branch == "stream"
    condition = "AND stream_dirty" if stream else ""
    # Read normalized Bronze payloads by publication time, never by crawl time.
    rows = db.execute(
        f"""SELECT payload, fingerprint, {branch}_at FROM processing_state
        JOIN raw_articles USING(article_key)
        WHERE published_at >= ? AND published_at < ? {condition}
        ORDER BY published_at, article_key""",
        [context or start, end],
    ).fetchall()
    frame = pl.DataFrame(
        [dict(json.loads(payload), input_fingerprint=digest) for payload, digest, _ in rows],
        infer_schema_length=None,
    )
    previous = dict(zip(frame["article_key"], (r[2] for r in rows)))
    frame = frame.with_columns(
        pl.col("pub_date").str.to_datetime(time_zone="UTC").alias("published_at")
    )
    directory = Path(runtime.settings["silver"])
    cached = {}
    if stream:
        defaults = {"is_duplicate": False, "duplicate_status": "unchecked"}
        tagged = frame.with_columns(
            [pl.lit(defaults.get(k), dtype=v).alias(k) for k, v in RESULT_COLUMNS.items()]
        )
    else:
        # Use only Silver versions proven to belong to these Bronze inputs.
        # Dedup sees enriched bodies, while stale/missing rows are processed afresh.
        for day in frame["published_at"].dt.date().unique():
            path = directory / "stream" / f"{day}.orc"
            if path.exists():
                valid = (
                    read_frame(path)
                    .filter(pl.col("processing_version") == runtime.version)
                    .join(
                        frame.select("article_key", "input_fingerprint"),
                        on=["article_key", "input_fingerprint"],
                        how="semi",
                    )
                )
                cached.update((row["article_key"], row) for row in valid.iter_rows(named=True))
        if cached:
            frame = frame.with_columns(
                pl.Series(
                    "content",
                    [
                        cached.get(key, {}).get("content") or body
                        for key, body in frame.select("article_key", "content").iter_rows()
                    ],
                    dtype=pl.String,
                )
            )
        with stage("content_dedup", frame.height):
            tagged = history_duplicates(frame).filter(pl.col("published_at") >= start)
            # Preserve already verified copies whose original has aged out of
            # this run. A changed article or changed original invalidates the link.
            prior = db.execute(
                """SELECT p.article_key, p.duplicate_of FROM processing_state p
                JOIN processing_state a ON p.duplicate_of=a.article_key
                WHERE p.published_at>=? AND p.published_at<? AND a.published_at<?
                AND (NOT p.batch_dirty OR p.revisit) AND NOT a.batch_dirty AND NOT a.duplicate""",
                [start, end, context or start],
            ).fetchall()
            if prior:
                links = dict(prior)
                keep = pl.col("article_key").is_in(list(links))
                tagged = tagged.with_columns(
                    (keep | pl.col("is_duplicate")).alias("is_duplicate"),
                    pl.when(keep)
                    .then(pl.lit("duplicate"))
                    .otherwise(pl.col("duplicate_status"))
                    .alias("duplicate_status"),
                    pl.col("article_key")
                    .replace_strict(links, default=pl.col("duplicate_of_article_key"))
                    .alias("duplicate_of_article_key"),
                )
        # Classification/extraction is independent of the duplicate flag.
        for key, duplicate in tagged.select("article_key", "is_duplicate").iter_rows():
            if key in cached:
                cached[key]["is_duplicate"] = duplicate
    result = process_rows(
        tagged, directory, runtime.annotations, runtime.enrich, cached
    ).with_columns(
        pl.col("normalized_url").alias("url"),
        pl.col("location_text").alias("location"),
        pl.col("evidence_json").alias("extraction_evidence"),
        pl.lit(runtime.version).alias("processing_version"),
    )
    # Read/replace only affected UTC days including the previous day on a date correction.
    days = {value.date() for key in result["article_key"] if (value := previous[key])}
    days.update(result["published_at"].dt.date().unique().to_list())
    for day in sorted(days):
        path = directory / branch / f"{day}.orc"
        part = result.filter(pl.col("published_at").dt.date() == day)
        if path.exists():
            original = read_frame(path)
            kept = original.join(result.select("article_key"), on="article_key", how="anti")
            part = pl.concat([kept, part], how="diagonal_relaxed")
            if not stream and original.sort("article_key").equals(part.sort("article_key")):
                continue
        with stage("silver_write", part.height):
            write_orc_atomic(part, path)
    return result


def checkpoint(db, branch, rows, late=False):
    # Mark only after Silver and all affected DuckDB stores have committed.
    db.register(
        "completed_rows",
        rows.select(
            "article_key", "accident_label", "is_duplicate", "duplicate_of_article_key"
        ).to_arrow(),
    )
    link = "duplicate_of=r.duplicate_of_article_key, revisit=false," if branch == "batch" else ""
    try:
        db.execute(
            f"""UPDATE processing_state AS p SET {branch}_dirty=false, {branch}_at=p.published_at,
            label=r.accident_label, duplicate=r.is_duplicate, {link} late=?
            FROM completed_rows r WHERE p.article_key=r.article_key""",
            [late],
        )
    finally:
        db.unregister("completed_rows")


def pending_days(db, branch, before=None):
    where = "" if before is None else "AND published_at < ?"
    return [
        r[0]
        for r in db.execute(
            f"""SELECT DISTINCT date_trunc('day',published_at) AS day
        FROM processing_state WHERE {branch}_dirty {where} ORDER BY day""",
            [] if before is None else [before],
        ).fetchall()
    ]


def stream_changes(runtime, serving):
    db = runtime.state.db
    for day in pending_days(db, "stream"):
        runtime.heartbeat("stream_delta", day=str(day))
        rows = silver_rows(runtime, day, day + timedelta(days=1), "stream")
        with stage("gold_write", rows.height):
            counts = apply_gold(
                runtime.settings["stream"], rows, STREAM_HOURS, runtime.settings, provisional=True
            )
        runtime.stats["stream"] = {"counts": counts}
        # Apply the same delta against the reconciled baseline, including corrections
        # and withdrawals. A canonical article is never appended a second time.
        with stage("serving", rows.height):
            apply_gold(serving, rows, STREAM_HOURS, runtime.settings, overlay=True)
        checkpoint(db, "stream", rows)


def batch_changes(runtime, now=None):
    db = runtime.state.db
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=BATCH_HOURS)
    # Late/backfill days are separate from the live window. Prior context is
    # read-only and included only for content dedup across midnight.
    # Late arrivals can precede already materialized articles. Revisit only
    # populated days whose matching could depend on those arrivals.
    days = pending_days(db, "batch", cutoff)
    if days:
        db.execute(
            """UPDATE processing_state AS p SET batch_dirty=true, revisit=true
            FROM (SELECT DISTINCT published_at AS t FROM processing_state
                  WHERE batch_dirty AND NOT revisit AND label='accident' AND published_at<?) d
            WHERE NOT p.batch_dirty AND p.label='accident'
              AND p.published_at BETWEEN d.t AND d.t + ? * INTERVAL '1 hour'""",
            [cutoff, BATCH_HOURS],
        )
        days = pending_days(db, "batch", cutoff)
    windows = [
        (day, min(cutoff, day + timedelta(days=1)), day - timedelta(days=1), True) for day in days
    ]
    end = now + timedelta(microseconds=1)
    if db.execute(
        "SELECT 1 FROM processing_state WHERE batch_dirty AND published_at BETWEEN ? AND ? LIMIT 1",
        [cutoff, now],
    ).fetchone():
        windows.append((cutoff, end, cutoff - timedelta(days=1) if days else None, False))
    for start, stop, context, late in windows:
        runtime.heartbeat("backfill" if late else "batch_window", start=str(start), end=str(stop))
        rows = silver_rows(runtime, start, stop, "batch", context=context)
        revisit = db.execute(
            "SELECT 1 FROM processing_state WHERE revisit AND published_at>=? AND published_at<? LIMIT 1",
            [start, stop],
        ).fetchone()
        with stage("gold_write", rows.height):
            counts = apply_gold(
                runtime.settings["canonical"],
                rows,
                BATCH_HOURS,
                runtime.settings,
                reconcile=True,
                revisit=bool(revisit),
            )
        runtime.stats["batch"] = {"counts": counts, "input": counts["articles"]}
        checkpoint(db, "batch", rows, late)
    return bool(windows)
