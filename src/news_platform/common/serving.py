"""Serve one canonical baseline with unconfirmed article changes overlaid."""

from datetime import datetime, timezone
from pathlib import Path
import shutil
import os
import json
import duckdb
from uuid import uuid4

import polars as pl

from news_platform.common.local_files import input_path_for
from news_platform.common.local_orc import read_frame
from news_platform.batch.repository import CanonicalRepository
from news_platform.matching.locking import writer_lock
from news_platform.streaming.repository import ProvisionalRepository
from . import publish
from .config import STREAM_HOURS, atomic_json
from .gold import apply_gold
from .metrics import observe


def content_token(path):
    # The token changes in the very same transaction as the logical Gold result.
    with duckdb.connect(str(path), read_only=True) as db:
        row = db.execute("SELECT token FROM a2_content").fetchone()
        return row[0] if row else "empty"


def reset_overlay(runtime, serving):
    # Both writers are closed here. If interrupted, the journal requests a fresh copy.
    temp = serving.with_suffix(".next")
    canonical = runtime.settings["canonical"]
    if content_token(serving) != content_token(canonical):
        shutil.copyfile(canonical, temp)
        temp.replace(serving)
    pending = runtime.state.db.execute("""SELECT article_key, stream_at::DATE FROM processing_state
        WHERE batch_dirty ORDER BY stream_at""").fetchall()
    days = {}
    for key, day in pending:
        days.setdefault(day, []).append(key)
    for day, keys in days.items():
        rows = read_frame(Path(runtime.settings["silver"]) / "stream" / f"{day}.orc")
        apply_gold(
            serving,
            rows.filter(pl.col("article_key").is_in(keys)),
            STREAM_HOURS,
            runtime.settings,
            overlay=True,
        )
    return len(pending)


def store_counts(path, repo_class):
    repo = repo_class(path)
    try:
        return repo.counts()
    finally:
        repo.close()


def publish_live(runtime, serving):
    state, settings = runtime.state, runtime.settings
    db = state.db
    total, sources, dup, unchecked, first, last = (
        db.execute("""SELECT count(*),count(DISTINCT source),
        count(*) FILTER(WHERE duplicate), count(*) FILTER(WHERE batch_dirty),
        min(published_at),max(published_at) FROM processing_state""").fetchone()
    )
    labels = dict.fromkeys(("accident", "uncertain", "not_accident", "skipped_video"), 0)
    labels.update(
        db.execute(
            "SELECT label,count(*) FROM processing_state WHERE NOT duplicate GROUP BY label"
        ).fetchall()
    )
    merged = store_counts(serving, CanonicalRepository)
    stream = store_counts(settings["stream"], ProvisionalRepository)
    counts = {
        "bronze": runtime.stats.get("bronze_inventory", {}),
        "silver": {"records": total, "sources": sources},
        "content_dedup": {
            "input": total,
            "duplicates": dup,
            "retained": total - dup,
            "unchecked": unchecked,
        },
        "filter": {"records": total - dup, **labels},
        "extraction": {"records": labels["accident"]},
        "gold": {**merged, "events": merged["accident_events"], "input": labels["accident"]},
        "streaming": {**stream, "events": stream["accident_events"]},
        "kafka": state.counts(),
    }
    archive = Path(settings.get("artifacts", publish.DATA_ARTIFACTS_DIR))
    with writer_lock(archive / "dashboard_publication"):
        generation = archive / "dashboard_snapshots" / ("a2_" + uuid4().hex[:16])
        target = generation / "gold" / "merged.duckdb"
        pointer = archive / "dashboard_current.json"
        previous = json.loads(pointer.read_text(encoding="utf8")) if pointer.exists() else {}
        token = content_token(serving)
        if (
            previous.get("run_id") == settings["run_id"]
            and previous.get("gold_token") == token
            and previous.get("revision") == state.meta("revision")
            and previous.get("batch_revision") == state.meta("batch_revision")
            and previous.get("pipeline_counts") == counts
            and (archive / previous["path"] / "gold" / "merged.duckdb").is_file()
        ):
            return previous
        target.parent.mkdir(parents=True)
        old = archive / previous.get("path", "") / "gold" / "merged.duckdb"
        if (
            previous.get("gold_token") == token
            and old.is_file()
            and old.resolve().is_relative_to(archive.resolve())
        ):
            try:
                os.link(old, target)  # Only link immutable snapshots, never the working DB.
            except OSError:
                shutil.copyfile(serving, target)
        else:
            shutil.copyfile(serving, target)
        observe(gold=merged, snapshot_bytes=target.stat().st_size)
        manifest = dict(
            gold_token=token,
            path=generation.relative_to(archive).as_posix(),
            architecture="A2",
            serving="merged",
            topic=settings["topic"],
            run_id=settings["run_id"],
            revision=state.meta("revision"),
            batch_revision=state.meta("batch_revision"),
            published_at=datetime.now(timezone.utc).isoformat(),
            articles=total,
            sources=sources,
            unique_articles=total - dup,
            processing_version=runtime.version,
            date_min=str(first),
            date_max=str(last),
            pipeline_counts=counts,
        )
        atomic_json(generation / "manifest.json", manifest)
        atomic_json(archive / "dashboard_current.json", manifest)
        return manifest


def published_accidents(snapshot):
    """Read the exact published accident payloads, without opening a live store."""
    snapshot = Path(snapshot)
    database = snapshot / "gold" / "merged.duckdb"
    if not database.exists():
        return read_frame(
            input_path_for(snapshot / "articles.orc")
        ), snapshot / "gold/batch/canonical.duckdb"
    with duckdb.connect(str(database), read_only=True) as db:
        rows = [
            json.loads(item[0])
            for item in db.execute(
                "SELECT extraction_payload FROM canonical_articles ORDER BY article_key"
            ).fetchall()
        ]
    if not rows:
        return pl.DataFrame(
            schema={
                "language": pl.String,
                "accident_label": pl.String,
                "is_duplicate": pl.Boolean,
                "article_key": pl.String,
            }
        ), database
    return pl.DataFrame(rows, infer_schema_length=None), database
