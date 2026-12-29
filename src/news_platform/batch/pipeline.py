"""Revision-fenced batch publication for partition workers."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from time import sleep
from typing import Callable

from news_platform.database.gold import RevisionConflict

BATCH_CONTRACT = "phase7-batch-v4"


def process_window(frame, window, directory, *, enrich=True, annotations=None, cached=None):
    """Process normalized Bronze rows with the A2 batch ordering and L1 context."""
    import polars as pl
    from news_platform.common.processing import classify_rows, extract_rows, version
    from news_platform.preprocessing.content_dedup import RESULT_COLUMNS
    from news_platform.preprocessing.history_dedup import history_duplicates

    dated = frame.with_columns(
        pl.col("pub_date").str.to_datetime(time_zone="UTC").alias("published_at")
    )
    context = dated.filter(
        pl.col("published_at").is_between(window.context, window.end, closed="left")
    )
    if context.is_empty():
        return context
    stamp = version()
    fingerprints = dict(context.select("article_key", "input_fingerprint").iter_rows())
    reusable = {
        key: row
        for key, row in (cached or {}).items()
        if key in fingerprints
        and row.get("processing_version") == stamp
        and row.get("input_fingerprint") == fingerprints[key]
    }
    classified = classify_rows(context, directory, annotations or {}, enrich, reusable)
    accidents = classified.filter(pl.col("accident_label") == "accident")
    # Replace every previous decision, including stale duplicate/candidate links.
    tagged = classified.drop([name for name in RESULT_COLUMNS if name in classified.columns])
    if accidents.height:
        labels = history_duplicates(accidents).select("article_key", *RESULT_COLUMNS)
        tagged = tagged.join(
            labels, on="article_key", how="left", validate="1:1", maintain_order="left"
        )
    else:
        tagged = tagged.with_columns(
            pl.lit(None, dtype=dtype).alias(name) for name, dtype in RESULT_COLUMNS.items()
        )
    tagged = tagged.filter(pl.col("published_at") >= window.start).with_columns(
        pl.col("is_duplicate").fill_null(False),
        pl.col("duplicate_status").fill_null("not_applicable"),
    )
    if tagged.is_empty():
        return tagged
    return extract_rows(tagged, enrich, reusable).with_columns(
        pl.col("normalized_url").alias("url"),
        pl.col("location_text").alias("location"),
        pl.col("evidence_json").alias("extraction_evidence"),
        pl.lit(stamp).alias("processing_version"),
    )


@dataclass(frozen=True)
class BatchWindow:
    start: datetime
    end: datetime
    context: datetime

    @classmethod
    def incremental(cls, cutoff: datetime):
        if cutoff.tzinfo is None or cutoff.utcoffset() is None:
            raise ValueError("Batch cutoff must carry a timezone")
        end = cutoff.astimezone(timezone.utc)
        start = end - timedelta(hours=72)
        return cls(start, end, start - timedelta(hours=24))


@dataclass(frozen=True)
class BatchProposal:
    upserts: dict
    deletes: dict
    publish_silver: Callable[[], None]


def publish_partition(store, operation_id, window, build_proposal, *, attempts=12, input_keys=None):
    """Recompute a partition against current Gold on concurrent writes.

    The worker must publish immutable, idempotent Silver manifests before Gold.
    A rejected proposal cannot change Gold or advance its checkpoint.
    """
    if attempts < 1:
        raise ValueError("At least one attempt is required")
    for attempt in range(attempts):
        # Keep complete L2 history for anchor promotion, but the input fence
        # and extracted tombstones only refer to this window plus L1 context.
        revision, snapshot = (
            store.snapshot(input_keys=input_keys) if input_keys is not None else store.snapshot()
        )
        proposal = build_proposal(window, revision, snapshot)
        proposal.publish_silver()
        try:
            return store.commit(
                operation_id, revision, proposal.upserts, proposal.deletes, source="batch"
            )
        except RevisionConflict:
            if attempt + 1 == attempts:
                raise
            sleep(min(0.25 * 2**attempt, 4))


def validate_inputs(previous, fingerprints, watermark):
    for key, fingerprint in fingerprints.items():
        current = previous.get(key)
        if (
            current
            and current.get("revision", 0) > watermark
            and current.get("input_fingerprint") != fingerprint
        ):
            raise RevisionConflict(
                "Bronze inputs changed while batch was running; rescan manifests"
            )


def cached_features(medallion, catalog, fingerprints):
    """A previous batch may have overwritten columns from an enriched stream."""
    import json
    from news_platform.common.processing import version

    current = version()
    for row in catalog.values():
        path = row.get("silver_manifest")
        if (
            not path
            or row.get("feature_manifest") == path
            or row.get("duplicate_status") == "unchecked"
        ):
            continue
        if row.get("raw_fingerprint") != fingerprints[row["_id"]]:
            continue
        if not path.startswith("silver/stream/") or not path.endswith(".manifest.json"):
            raise ValueError("Invalid Silver reference")
        manifest = json.loads(medallion.hdfs.read(path))
        if manifest["path"] != path.removesuffix(".manifest.json") + ".orc":
            raise ValueError("Invalid Silver shard path")
        from news_platform.storage.medallion import silver_member

        feature = silver_member(medallion.rows(manifest), row["_id"])
        if feature["article_key"] != row["_id"]:
            raise ValueError("Silver key mismatch")
        if (
            feature["processing_version"] == current
            and feature["input_fingerprint"] == fingerprints[row["_id"]]
        ):
            row.update(feature)
            row["feature_manifest"] = path
    return catalog


def reconcile_window(
    store,
    medallion,
    normalized_rows,
    window,
    directory,
    operation_id,
    *,
    enrich=True,
    watermark=None,
    revisit=False,
):
    """Run filtering, accident-only L1, extraction and A2 L2 for a frozen set of normalized inputs."""
    import polars as pl
    from news_platform.matching.kernel import portable, propose_gold

    normalized = pl.DataFrame(normalized_rows, infer_schema_length=None)
    if normalized.is_empty():
        return None
    from news_platform.common.processing import review_annotations

    fingerprints = dict(normalized.select("article_key", "input_fingerprint").iter_rows())
    if watermark is None:
        watermark = store.db.head.find_one({"_id": "gold"})["revision"]
    cached = {
        row["_id"]: row for row in store.db.catalog.find({"_id": {"$in": list(fingerprints)}})
    }
    cached_features(medallion, cached, fingerprints)
    silver = process_window(
        normalized,
        window,
        directory,
        enrich=enrich,
        cached=cached,
        annotations=review_annotations(),
    )
    if silver.is_empty():
        return None
    rows_by_day = {}
    for row in silver.iter_rows(named=True):
        day = row["published_at"].date().isoformat()
        rows_by_day.setdefault(day, []).append(portable(row))

    def proposal(_, revision, snapshot):
        previous = {row["_id"]: row for row in snapshot.get("catalog", ())}
        validate_inputs(previous, fingerprints, watermark)
        upserts, deletes = propose_gold(snapshot, silver, 72, reconcile=True, revisit=revisit)
        rows = [row for partition in rows_by_day.values() for row in partition]
        upserts["catalog"] = [
            dict(
                previous.get(row["article_key"], {}),
                **row,
                _id=row["article_key"],
                feature_manifest=cached.get(row["article_key"], {}).get("silver_manifest"),
            )
            for row in rows
        ]
        upserts["extracted"] = [
            dict(row, _id=row["article_key"]) for row in rows if row["accident_label"] == "accident"
        ]
        extracted = {row["_id"] for row in snapshot.get("extracted", ())}
        deletes["extracted"] = [
            row["article_key"]
            for row in rows
            if row["accident_label"] != "accident" and row["article_key"] in extracted
        ]

        def publish():
            for day, partition in rows_by_day.items():
                medallion.publish("silver/batch", day, operation_id, partition)

        return BatchProposal(upserts, deletes, publish)

    return publish_partition(store, operation_id, window, proposal, input_keys=tuple(fingerprints))


def run_window(store, medallion, window, *, enrich=True):
    """Normalize a frozen list of Bronze manifests with the existing A2 journal."""
    import json
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace
    from news_platform.common.processing import version
    from news_platform.common.state import State
    from news_platform.streaming.relay import envelope
    from news_platform.storage.medallion import digest, json_bytes

    watermark = getattr(medallion, "watermark", None)
    if watermark is None:
        watermark = store.db.head.find_one({"_id": "gold"})["revision"]
    manifests = []
    day = window.context.date()
    while day <= window.end.date():
        manifests.extend(medallion.manifests("bronze", day.isoformat()))
        day += timedelta(days=1)
    manifests.sort(key=lambda item: item[0])
    revisit = getattr(medallion, "revisit", False)
    operation = "batch-" + digest(
        json_bytes(
            [
                revisit,
                getattr(medallion, "dependencies", []),
                BATCH_CONTRACT,
                window.context.isoformat(),
                window.start.isoformat(),
                window.end.isoformat(),
                version(),
                enrich,
                [(path, manifest["sha256"]) for path, manifest in manifests],
            ]
        )
    )
    existing = store.db.revisions.find_one({"operation_id": operation}, {"_id": 1})
    if existing:
        return existing["_id"]
    with TemporaryDirectory() as temp:
        directory = Path(temp)
        state = State(directory / "articles.duckdb")
        try:
            # Bound the private staging journal. Gold is still committed once
            # per complete window, after every shard passes validation.
            state.db.execute("SET threads=1")
            state.db.execute("SET memory_limit='768MB'")
            offset = 0
            for path, manifest in manifests:
                records = []
                for ordinal, article in enumerate(medallion.rows(manifest)):
                    value = json_bytes(envelope(article, path, manifest, ordinal))
                    records.append(
                        SimpleNamespace(
                            topic="phase7-bronze", partition=0, offset=offset, value=value
                        )
                    )
                    offset += 1
                    if len(records) == 256:
                        if state.ingest(records)["quarantined"]:
                            raise ValueError(f"Malformed Bronze observations: {path}")
                        records.clear()
                if records and state.ingest(records)["quarantined"]:
                    raise ValueError(f"Malformed Bronze observations: {path}")
            raw = state.db.execute(
                "SELECT payload, fingerprint FROM raw_articles ORDER BY article_key"
            ).fetchall()
            normalized = [
                dict(json.loads(payload), input_fingerprint=fingerprint)
                for payload, fingerprint in raw
            ]
        finally:
            state.db.close()
        return reconcile_window(
            store,
            medallion,
            normalized,
            window,
            directory,
            operation,
            enrich=enrich,
            watermark=watermark,
            revisit=revisit,
        )


def main():
    import argparse
    from news_platform.database.gold import GoldStore
    from news_platform.streaming.relay import mongo
    from news_platform.storage.medallion import Medallion

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cutoff", required=True, type=datetime.fromisoformat)
    parser.add_argument("--no-enrich", action="store_true")
    args = parser.parse_args()
    client, database = mongo()
    try:
        store = GoldStore(database)
        store.initialize()
        result = run_window(
            store, Medallion(), BatchWindow.incremental(args.cutoff), enrich=not args.no_enrich
        )
        print(result)
    finally:
        client.close()


if __name__ == "__main__":
    main()
