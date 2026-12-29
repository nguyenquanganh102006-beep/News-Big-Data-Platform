"""Promote validated Silver/Gold into an immutable bilingual dashboard snapshot.

Publication consumes frozen stage results; it does not claim a new broker run
or refetch pages. All inputs and promoted databases are fingerprinted.
"""

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
from uuid import uuid4

import duckdb
import polars as pl

from news_platform.common.local_files import input_path_for, write_snapshot
from news_platform.common.local_orc import read_frame, write_frame
from news_platform.common.config import atomic_json
from news_platform.config import DATA_DIR, DATA_ARTIFACTS_DIR
from news_platform.matching.locking import writer_lock
from news_platform.preprocessing.content_dedup import _plain, _utc, detect_duplicate_articles
from news_platform.preprocessing.duplicate_evidence import content_key


def digest(path):
    value = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(chunk)
    return value.hexdigest()


def copy_immutable(source, destination):
    """Closed generation databases are immutable; share storage on one volume."""
    try:
        os.link(source, destination)
    except OSError:
        shutil.copy2(source, destination)


def missing_valid_history(old, current_keys):
    """Retain missing articles, never resurrect superseded resource/enclosure rows."""
    from news_platform.preprocessing.history_urls import invalid_history_url

    extra = old.filter(~pl.col("article_key").is_in(current_keys.implode()))
    return extra.filter(
        pl.Series(
            [invalid_history_url(url) != "non_article_resource" for url in extra["link"]],
            dtype=pl.Boolean,
        )
    )


def selected_value(evidence, field):
    values = [
        item.get("value")
        for item in evidence.get(field, [])
        if item.get("selected")
        and not item.get("source_conflict")
        and item.get("value") is not None
    ]
    return values[0] if values and len(set(values)) == 1 else None


def enrich_gold(path, prefix):
    """Add queryable geography/language views without guessing missing facts."""
    with duckdb.connect(str(path)) as db:
        articles = db.execute(
            f"SELECT article_key,extraction_payload FROM {prefix}articles"
        ).fetchall()
        languages = {key: json.loads(payload).get("language") for key, payload in articles}
        links = db.execute(f"SELECT article_key,event_id FROM {prefix}event_articles").fetchall()
        grouped = {}
        for key, event in links:
            if languages.get(key):
                grouped.setdefault(event, set()).add(languages[key])
        rows = []
        for event, evidence in db.execute(
            f"SELECT event_id,aggregation_evidence FROM {prefix}events"
        ).fetchall():
            evidence = json.loads(evidence)
            rows.append(
                {
                    "event_id": event,
                    **{
                        f: selected_value(evidence, f)
                        for f in ("country", "region", "city", "road", "incident_date")
                    },
                    "languages": " | ".join(sorted(grouped.get(event, set()))),
                }
            )
        schema = {
            c: pl.String
            for c in ("event_id", "country", "region", "city", "road", "incident_date", "languages")
        }
        facts = pl.DataFrame(rows, schema=schema)
        db.register("incoming_geography", facts.to_arrow())
        db.execute(
            f"CREATE OR REPLACE TABLE {prefix}dashboard_event_facts AS SELECT * FROM incoming_geography"
        )
        db.execute(f"""CREATE OR REPLACE VIEW {prefix}dashboard_events AS
            SELECT e.*,f.country,f.region,f.city,f.road,f.incident_date,f.languages
            FROM {prefix}events e LEFT JOIN {prefix}dashboard_event_facts f USING(event_id)""")
        fields = ",".join(
            f"json_extract_string(extraction_payload,'$.{f}') AS {f}"
            for f in (
                "country",
                "region",
                "city",
                "road",
                "incident_date",
                "language",
                "country_method",
                "publisher_country",
            )
        )
        db.execute(
            f"CREATE OR REPLACE VIEW {prefix}dashboard_articles AS SELECT a.*,{fields} FROM {prefix}articles a"
        )
        counts = {
            label: db.execute(f"SELECT count(*) FROM {prefix}{table}").fetchone()[0]
            for label, table in (
                ("articles", "articles"),
                ("events", "events"),
                ("event_articles", "event_articles"),
            )
        }
        counts["pending_reviews"] = db.execute(
            f"SELECT count(*) FROM {prefix}match_reviews WHERE status='pending'"
        ).fetchone()[0]
        assert counts["event_articles"] + counts["pending_reviews"] == counts["articles"]
        assert (
            db.execute(f"SELECT count(*) FROM {prefix}dashboard_events").fetchone()[0]
            == counts["events"]
        )
        db.execute("CHECKPOINT")
        return counts


def stage(
    data_root=DATA_DIR, artifacts_root=DATA_ARTIFACTS_DIR, catalog_path=None, resume_batch=None
):
    data, archive = Path(data_root).resolve(), Path(artifacts_root).resolve()
    audit = archive / "identity_deep_review_20261129"
    verified = json.loads((audit / "summary.json").read_text(encoding="utf-8"))
    for relative, expected in verified["code_sha256"].items() if catalog_path is None else []:
        if digest(Path(__file__).resolve().parents[3] / relative) != expected:
            raise ValueError(f"Identity code changed since verified run: {relative}")
    pointer = json.loads((data / "silver/accident_filter_current.json").read_text(encoding="utf-8"))
    sources = []
    for language, value in pointer["datasets"].items():
        path = Path(value)
        path = input_path_for(
            path if path.suffix in (".parquet", ".orc") else path / "classified.orc"
        )
        sources.append(({"english": "en", "vietnamese": "vi"}.get(language, language), path))
    sources.append(
        (
            "en",
            archive
            / "english_screen_review/scope_recall_validation_20261129/additional_411_classified.parquet",
        )
    )
    if catalog_path is not None:
        sources = [(None, Path(catalog_path))]
    frames = []
    inputs = []
    for language, path in sources:
        frame = read_frame(path)
        if "pub_date" not in frame.columns:
            frame = frame.with_columns(
                (
                    pl.col("published_at")
                    if "published_at" in frame.columns
                    else pl.lit(None, dtype=pl.String)
                ).alias("pub_date")
            )
        frame = frame.with_columns(
            pl.col("pub_date")
            .map_elements(_utc, return_dtype=pl.Datetime("us", "UTC"))
            .alias("pub_date")
        )
        if language is not None:
            frame = frame.with_columns(pl.lit(language).alias("language"))
        frames.append(frame)
        inputs.append({"path": str(path), "sha256": digest(path), "rows": frame.height})
    catalog = pl.concat(frames, how="diagonal_relaxed")
    assert catalog["article_key"].n_unique() == catalog.height
    # Retain the newer Vietnamese sources from the previous publication, too.
    # Reviewed current inputs win by key; only missing historical rows replay.
    from .data import discover_datasets
    from news_platform.classification.classifier import classify_article
    from news_platform.config.crawlers import RSS_SOURCES

    previous_root = next(iter(discover_datasets(data, archive).values()))
    previous_catalog = input_path_for(previous_root / "articles.orc")
    extra = pl.DataFrame()
    if previous_catalog.is_file():
        old = read_frame(previous_catalog)
        extra = missing_valid_history(old, catalog["article_key"])
        if extra.height:
            extra_rows = []
            for row in extra.to_dicts():
                language = RSS_SOURCES.get(row["source"], {}).get("language") or row.get("language")
                if language not in ("vi", "en"):
                    raise ValueError("Historical source has no configured language")
                decision = classify_article(
                    row["title"],
                    row.get("description"),
                    row.get("content"),
                    language=language,
                    link=row.get("link"),
                )
                row.update(
                    language=language,
                    accident_label=decision.label,
                    filter_reason=decision.reason,
                    filter_evidence=decision.evidence,
                    filter_version=decision.version,
                    pub_date=_utc(row.get("pub_date")),
                )
                extra_rows.append(row)
            extra = pl.DataFrame(extra_rows, infer_schema_length=None)
            catalog = pl.concat([catalog, extra], how="diagonal_relaxed")
            inputs.append(
                {
                    "path": str(previous_catalog),
                    "sha256": digest(previous_catalog),
                    "rows_replayed": extra.height,
                }
            )
    assert catalog["article_key"].n_unique() == catalog.height
    print(
        f"[Publication] {catalog.height} historical articles; {extra.height} older-source articles reclassified",
        flush=True,
    )
    if catalog_path is not None and catalog.filter(pl.col("accident_label") == "duplicate").height:
        from news_platform.config.article_sources import source_language

        records = catalog.to_dicts()
        for row in records:
            if row["accident_label"] == "duplicate":
                decision = classify_article(
                    row.get("title"),
                    row.get("description"),
                    row.get("content"),
                    language=source_language(row["source"]),
                    link=row.get("link"),
                )
                row.update(
                    accident_label=decision.label,
                    filter_reason=decision.reason,
                    filter_evidence=decision.evidence,
                    filter_version=decision.version,
                )
        catalog = pl.DataFrame(records, infer_schema_length=None)
    # RSS comparison is bounded; saved-body differences are guarded below.
    from news_platform.preprocessing.history_dedup import history_duplicates

    dedup_input = catalog.select(
        "article_key", "source", "language", "title", "description", "pub_date"
    )
    if catalog_path is not None:
        rss = history_duplicates(
            dedup_input,
            progress=lambda done, total: print(
                f"[Publication dedup] {done}/{total} days", flush=True
            ),
        )
    else:
        rss = detect_duplicate_articles(dedup_input)
    columns = [
        "is_duplicate",
        "duplicate_of_article_key",
        "duplicate_similarity",
        "duplicate_algorithm",
        "duplicate_status",
        "duplicate_candidate_of_article_key",
        "duplicate_candidate_similarity",
    ]
    for column in columns:
        if column in catalog.columns:
            catalog = catalog.drop(column)
    catalog = catalog.join(rss.select("article_key", *columns), on="article_key", how="left")
    catalog = catalog.with_columns(
        pl.col("is_duplicate").fill_null(False),
        pl.col("duplicate_status").fill_null("unique"),
        pl.col("duplicate_algorithm").fill_null("undated-retained"),
    )
    # RSS equality cannot discard a saved body which adds or changes content.
    duplicate_rows = catalog.filter(pl.col("is_duplicate"))
    anchors = duplicate_rows["duplicate_of_article_key"].drop_nulls().unique()
    body_view = catalog.select(
        "article_key",
        pl.col("content")
        if "content" in catalog.columns
        else pl.lit(None, dtype=pl.String).alias("content"),
    )
    original_bodies = dict(
        body_view.filter(pl.col("article_key").is_in(anchors.implode())).iter_rows()
    )
    body_holds = []
    for row in duplicate_rows.iter_rows(named=True):
        a, b = _plain(row.get("content")), _plain(original_bodies[row["duplicate_of_article_key"]])
        if bool(a) != bool(b) or (a and content_key(a) != content_key(b)):
            body_holds.append(row["article_key"])
    if body_holds:
        hold = pl.col("article_key").is_in(body_holds)
        catalog = catalog.with_columns(
            pl.when(hold)
            .then(pl.col("duplicate_of_article_key"))
            .otherwise(pl.col("duplicate_candidate_of_article_key"))
            .alias("duplicate_candidate_of_article_key"),
            pl.when(hold)
            .then(pl.col("duplicate_similarity"))
            .otherwise(pl.col("duplicate_candidate_similarity"))
            .alias("duplicate_candidate_similarity"),
        )
        catalog = catalog.with_columns(
            pl.when(hold).then(False).otherwise(pl.col("is_duplicate")).alias("is_duplicate"),
            pl.when(hold)
            .then(pl.lit("candidate"))
            .otherwise(pl.col("duplicate_status"))
            .alias("duplicate_status"),
            pl.when(hold)
            .then(None)
            .otherwise(pl.col("duplicate_of_article_key"))
            .alias("duplicate_of_article_key"),
            pl.when(hold)
            .then(None)
            .otherwise(pl.col("duplicate_similarity"))
            .alias("duplicate_similarity"),
        )
    extracted = (
        read_frame(audit / "events_release/deduplicated.parquet")
        if catalog_path is None
        else catalog.filter(
            (pl.col("accident_label") == "accident") & pl.col("extraction_version").is_not_null()
        )
    )
    global_duplicates = set(catalog.filter(pl.col("is_duplicate"))["article_key"])
    confirmed = set(
        catalog.filter((pl.col("accident_label") == "accident") & ~pl.col("is_duplicate"))[
            "article_key"
        ]
    )
    from news_platform.config.extractors import EXTRACT_SCHEMA
    from news_platform.extraction.accident import extract_frame

    missing = confirmed - set(extracted["article_key"])
    if missing:
        fresh = extract_frame(catalog.filter(pl.col("article_key").is_in(list(missing))))
        extracted = pl.concat([extracted, fresh], how="diagonal_relaxed")
    fields = [f for f in EXTRACT_SCHEMA if f in extracted.columns]
    catalog = catalog.drop([f for f in fields if f in catalog.columns]).join(
        extracted.select("article_key", *fields), on="article_key", how="left"
    )
    run = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid4().hex[:8]
    gold = data / "gold/bilingual" / run
    silver = data / "silver/bilingual" / run
    generation = archive / "dashboard_snapshots" / ("bilingual_" + run)
    for path in (gold, silver, generation):
        path.mkdir(parents=True, exist_ok=False)
    write_frame(catalog, silver / "catalog.orc")
    snapshot_catalog = write_snapshot(catalog, generation / "articles", data)
    write_frame(extracted, silver / "extracted.orc")
    # Gold receives confirmed scope only. Scope questions remain in the full
    # catalog; matching reviews keep confirmed reports with incomplete identity.
    eligible = catalog.filter(pl.col("article_key").is_in(list(confirmed)))
    paths = {}
    input_dir = silver / "matching_inputs"
    input_dir.mkdir()
    for source in sorted(eligible["source"].unique().to_list()):
        path = input_dir / (str(len(paths)) + ".orc")
        write_frame(eligible.filter(pl.col("source") == source), path)
        paths[source] = path
    from news_platform.batch.run import run_batch
    from news_platform.common.projection import stream_projection
    from news_platform.config import MatchConfig

    print(f"[Publication] {len(confirmed)} confirmed reports entering matching", flush=True)
    if resume_batch is None:
        batch = run_batch(paths, gold / "canonical.duckdb", config=MatchConfig())
    else:
        from news_platform.matching.service import MatchingService

        with duckdb.connect(str(resume_batch), read_only=True) as saved:
            summary, configuration = saved.execute(
                "SELECT summary,config FROM canonical_event_runs"
            ).fetchone()
        batch = json.loads(summary)
        expected = {source: digest(path) for source, path in paths.items()}
        previous = {entry["source"]: entry["sha256"] for entry in batch["input_manifest"]}
        if expected != previous or json.loads(configuration) != json.loads(
            json.dumps(MatchingService(MatchConfig()).config_values, default=str)
        ):
            raise ValueError("Cannot resume batch: input or matching configuration changed")
        shutil.copy2(resume_batch, gold / "canonical.duckdb")
        batch["resumed_from"] = str(resume_batch)
        batch["database_path"] = str(gold / "canonical.duckdb")
        print("[Publication] Reused completed batch after input/config verification", flush=True)
    stream = stream_projection(
        paths, catalog, gold / "provisional.duckdb", config=MatchConfig(radius_hours=24)
    )
    db_counts = {}
    gold_files = {}
    for mode, source, prefix, name in [
        ("batch", "batch.duckdb", "canonical_", "canonical.duckdb"),
        ("streaming", "stream.duckdb", "provisional_", "provisional.duckdb"),
    ]:
        destination = gold / name
        db_counts[mode] = enrich_gold(destination, prefix)
        target = generation / "gold" / mode / name
        target.parent.mkdir(parents=True)
        copy_immutable(destination, target)
        gold_files[mode] = {
            "path": str(destination),
            "sha256": digest(destination),
            "snapshot_sha256": digest(target),
        }
        assert gold_files[mode]["sha256"] == gold_files[mode]["snapshot_sha256"]
        with duckdb.connect(str(destination), read_only=True) as db:
            linked = {
                r[0]
                for r in db.execute(f"SELECT article_key FROM {prefix}event_articles").fetchall()
            }
            if not linked <= confirmed:
                raise ValueError("Gold contains unconfirmed or duplicate articles")
    unique = catalog.filter(~pl.col("is_duplicate"))
    labels = {
        k: unique.filter(pl.col("accident_label") == k).height
        for k in ("accident", "uncertain", "not_accident")
    }
    counts = {
        "silver": {
            "records": catalog.height,
            "sources": catalog["source"].n_unique(),
            "english": catalog.filter(pl.col("language") == "en").height,
            "vietnamese": catalog.filter(pl.col("language") == "vi").height,
        },
        "content_dedup": {
            "input": catalog.height,
            "duplicates": catalog.filter(pl.col("is_duplicate")).height,
            "retained": unique.height,
            "candidates_retained": unique.filter(pl.col("duplicate_status") == "candidate").height,
            "saved_body_holds": len(body_holds),
        },
        "filter": {"records": unique.height, **labels},
        "extraction": {
            "records": len(confirmed),
            "confirmed": len(confirmed),
            "input_matching": len(confirmed),
            "stored_reference_rows": extracted.height - len(confirmed),
        },
        "gold": {"input": db_counts["batch"]["articles"], **db_counts["batch"]},
        "streaming": db_counts["streaming"],
    }
    manifest = {
        "path": generation.relative_to(archive).as_posix(),
        "architecture": "bilingual-reviewed-silver",
        "run_id": run,
        "published_at": datetime.now(timezone.utc).isoformat(),
        "articles": catalog.height,
        "coverage": (
            "All saved classified VI/EN history and additional RSS cache; reviewed extraction and matching promoted without recrawling."
            if catalog_path is None
            else "Historical crawl merged with existing corpus; Kafka ingestion, shared preprocessing and two event projections."
        ),
        "pipeline_counts": counts,
        "inputs": inputs,
        "gold_files": gold_files,
        "silver_catalog": str(silver / "catalog.orc"),
        "catalog_sha256": digest(snapshot_catalog),
        "identity_report": str(audit / "summary.json"),
        "gold_input_provenance": "Rebuilt from all confirmed saved VI/EN Silver; reviewed extraction reused, new historical-source reports extracted offline",
        "historical_rows_replayed": extra.height,
        "matching": {"batch": batch, "stream": stream},
        "validation": {"ready": False},
        "body_requests": 0,
    }
    atomic_json(generation / "manifest.json", manifest)
    stage_file = archive / "bilingual_gold" / run / "staged.json"
    atomic_json(stage_file, manifest)
    return stage_file, manifest


def activate(stage_file, artifacts_root=DATA_ARTIFACTS_DIR):
    archive = Path(artifacts_root).resolve()
    manifest = json.loads(Path(stage_file).read_text(encoding="utf-8"))
    generation = (archive / manifest["path"]).resolve()
    if not generation.is_relative_to(archive) or not manifest.get("validation", {}).get("ready"):
        raise ValueError("Snapshot needs validation before activation")
    if digest(input_path_for(generation / "articles.orc")) != manifest["catalog_sha256"]:
        raise ValueError("Catalog changed")
    for mode, meta in manifest["gold_files"].items():
        filename = "canonical.duckdb" if mode == "batch" else "provisional.duckdb"
        if digest(generation / "gold" / mode / filename) != meta["snapshot_sha256"]:
            raise ValueError("Gold snapshot changed")
    with writer_lock(archive / "dashboard_publication"):
        old = archive / "dashboard_current.json"
        if old.exists():
            shutil.copy2(old, Path(stage_file).with_name("previous_dashboard_pointer.json"))
        atomic_json(generation / "manifest.json", manifest)
        atomic_json(old, manifest)
    return manifest
