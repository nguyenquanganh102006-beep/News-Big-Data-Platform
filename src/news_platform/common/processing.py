"""Shared A2 classification and extraction. Callers choose when to apply L1."""

import hashlib
import json
from pathlib import Path

import polars as pl

from news_platform.common.local_files import write_orc_atomic
from news_platform.common.local_orc import read_frame
from news_platform.config import DATA_ARTIFACTS_DIR
from news_platform.config.article_sources import ARTICLE_LANGUAGES, source_language
from news_platform.config.extractors import EXTRACT_SCHEMA
from news_platform.extraction.accident import extract_frame
from news_platform.extraction.vnexpress import fetch_vnexpress_locations
from news_platform.classification.classifier import classify_article
from news_platform.classification.body_fetch import enrich_candidate_bodies
from news_platform.preprocessing.history_dedup import history_duplicates
from news_platform.streaming.pipeline import clean_article
from news_platform.streaming.message import normalize_article
from .state import signature
from .metrics import measured
from .config import atomic_json

OUTPUT = [
    "content",
    "body_fetch_status",
    "body_fetch_url",
    "accident_label",
    "filter_reason",
    "filter_evidence",
    "filter_version",
    "review_override_applied",
    *EXTRACT_SCHEMA,
]
REVIEW = Path(DATA_ARTIFACTS_DIR) / "filter_review_20261117/full_review/reviewed_classified.parquet"


def version():
    root = Path(__file__).resolve().parents[1]
    paths = [
        root / name
        for name in (
            "common/processing.py",
            "classification/accident.py",
            "classification/classifier.py",
            "classification/body_fetch.py",
            "config/filters.py",
            "extraction/accident.py",
            "config/extractors.py",
            "preprocessing/content_dedup.py",
            "streaming/message.py",
            "streaming/pipeline.py",
            "common/state.py",
            "matching/profile.py",
            "matching/matching.py",
            "matching/service.py",
            "config/events.py",
        )
    ]
    digest = hashlib.sha256(b"".join(path.read_bytes() for path in paths))
    for name in (
        "common/windows.py",
        "common/gold.py",
        "common/config.py",
        "extraction/english.py",
        "extraction/temporal.py",
        "matching/location.py",
        "matching/adapter.py",
        "matching/repository.py",
        "matching/similarity.py",
        "extraction/geography.py",
        "config/geonames_admin1.json",
        "config/geonames_supplement.json",
    ):
        digest.update((root / name).read_bytes())
    for name in (
        "extraction/publisher_country.py",
        "config/publisher_countries.json",
        "matching/aggregation.py",
    ):
        digest.update((root / name).read_bytes())
    digest.update((root / "preprocessing/duplicate_evidence.py").read_bytes())
    digest.update((root / "matching/identity_evidence.py").read_bytes())
    digest.update((root / "preprocessing/history_dedup.py").read_bytes())
    digest.update((root / "config/publisher_feeds.json").read_bytes())
    digest.update((root / "config/english_publisher_feeds.json").read_bytes())
    digest.update((root / "config/article_sources.py").read_bytes())
    digest.update((root / "preprocessing/article_normalization.py").read_bytes())
    if REVIEW.exists():
        digest.update(REVIEW.read_bytes())
    return digest.hexdigest()


def review_annotations():
    result = {}
    if not REVIEW.exists():
        return result
    for raw in read_frame(REVIEW).iter_rows(named=True):
        try:
            raw["pub_date"] = str(raw.get("pub_date") or "")
            raw["description"] = raw.get("description") or ""
            row = clean_article(normalize_article(raw))
            row["pub_date"] = row["pub_date"].isoformat()
            result[row["article_key"]] = (
                signature(row),
                raw["accident_label"],
                raw.get("filter_reason") or "reviewed_scope",
            )
        except (ValueError, TypeError):
            continue
    return result


def prepare(frame, directory, annotations=None, enrich=True):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    stamp = version()
    cache_path, stamp_path = directory / "catalog.orc", directory / "processing_version.json"
    cached = {}
    if (
        cache_path.exists()
        and stamp_path.exists()
        and json.loads(stamp_path.read_text())["version"] == stamp
    ):
        cached = {r["article_key"]: r for r in read_frame(cache_path).iter_rows(named=True)}
    annotations = annotations or {}
    frame = frame.drop(
        [
            c
            for c in frame.columns
            if c.startswith("prefilter_")
            or c
            in ("rss_review_priority", "rss_final_keep", "english_scope_classification_required")
        ]
    )
    tagged = history_duplicates(frame)
    catalog = process_rows(tagged, directory, annotations, enrich, cached)
    write_orc_atomic(catalog, cache_path)
    atomic_json(
        stamp_path, {"version": stamp, "review_reference": str(REVIEW) if REVIEW.exists() else None}
    )
    paths = {}
    for source in sorted(catalog["source"].unique().to_list()):
        part = catalog.filter(pl.col("source") == source)
        write_orc_atomic(part, directory / "deduplicated" / f"{source}.orc")
        write_orc_atomic(
            part.filter(~pl.col("is_duplicate")),
            directory / "filtered" / source / "classified.orc",
        )
        path = directory / "accidents" / f"{source}.orc"
        write_orc_atomic(
            part.filter((~pl.col("is_duplicate")) & (pl.col("accident_label") == "accident")), path
        )
        paths[source] = path
    return catalog, paths


FILTER_OUTPUT = [name for name in OUTPUT if name not in EXTRACT_SCHEMA]


def classify_rows(frame, directory, annotations, enrich, cached):
    """Only classify and enrich. Cached features must come from the current version."""
    results = []
    for row in frame.iter_rows(named=True):
        # Establish optional payload fields before both fresh processing and
        # cache restoration, including their insertion order in the schema.
        row.setdefault("body_fetch_status", None)
        row.setdefault("body_fetch_url", None)
        old = cached.get(row["article_key"])
        if (
            old
            and old["input_fingerprint"] == row["input_fingerprint"]
            and old.get("accident_label")
        ):
            row.update({name: old.get(name) for name in FILTER_OUTPUT})
        else:
            decision = measured(
                "filtering",
                classify_article,
                row["title"],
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
                review_override_applied=False,
            )
            reviewed = annotations.get(row["article_key"])
            if reviewed and reviewed[0] == row["input_fingerprint"]:
                row.update(
                    accident_label=reviewed[1],
                    filter_reason=reviewed[2],
                    filter_version=decision.version + "+reviewed-input",
                    review_override_applied=True,
                )
            # Duplicate status is independent of the three scope labels. A later
            # wider history/body comparison may retain this row as a candidate.
            # Use the upstream body evidence before extraction/matching. Keep
            # Bronze and its fingerprint intact; fetched text belongs to Silver.
            if enrich and row["accident_label"] in ("accident", "uncertain"):
                row = enrich_candidate_bodies(
                    pl.DataFrame([row], infer_schema_length=None),
                    directory / "body_cache" / f"{row['source']}.orc",
                ).row(0, named=True)
                if not row["review_override_applied"]:
                    decision = measured(
                        "filtering",
                        classify_article,
                        row["title"],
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
                if row.get("body_fetch_status") in (
                    "video_without_body",
                    "cached_video_without_body",
                ):
                    row.update(accident_label="skipped_video", filter_reason="video_without_body")
        results.append(row)
    return pl.DataFrame(results, infer_schema_length=None)


def extract_rows(classified, enrich, cached):
    """Restore valid Silver evidence or extract it after the caller's L1 stage."""
    results, vne_new = [], []
    for row in classified.iter_rows(named=True):
        old = cached.get(row["article_key"])
        if row["accident_label"] != "accident":
            for name, dtype in EXTRACT_SCHEMA.items():
                row[name] = [] if dtype.base_type() == pl.List else None
        elif (
            old
            and old["input_fingerprint"] == row["input_fingerprint"]
            and old.get("accident_label") == "accident"
            and old.get("evidence_json")
            and EXTRACT_SCHEMA.keys() <= old.keys()
        ):
            row.update({name: old[name] for name in EXTRACT_SCHEMA})
        else:
            row = measured(
                "extraction", extract_frame, pl.DataFrame([row], infer_schema_length=None)
            ).row(0, named=True)
            if row["source"] == "vnexpress":
                vne_new.append(len(results))
        results.append(row)
    if enrich and vne_new:
        incoming = pl.DataFrame([results[index] for index in vne_new], infer_schema_length=None)
        locations = fetch_vnexpress_locations(incoming)
        enriched = measured("extraction", extract_frame, incoming, locations)
        for index, row in zip(vne_new, enriched.iter_rows(named=True)):
            results[index] = row
    catalog = pl.DataFrame(results, infer_schema_length=None).with_columns(
        [pl.col(name).cast(dtype) for name, dtype in EXTRACT_SCHEMA.items()]
        + [pl.col(name).cast(pl.String) for name in ("body_fetch_status", "body_fetch_url")]
    )
    catalog = catalog.with_columns(
        pl.col("source").replace_strict(ARTICLE_LANGUAGES).alias("language")
    )
    return catalog


def process_rows(tagged, directory, annotations, enrich, cached):
    """Legacy A2 and Streaming keep the direct filter -> extraction path."""
    if cached:
        cached = {
            key: cached[key]
            for key, duplicate in tagged.select("article_key", "is_duplicate").iter_rows()
            if key in cached and cached[key]["is_duplicate"] == duplicate
        }
    classified = classify_rows(tagged, directory, annotations, enrich, cached)
    return extract_rows(classified, enrich, cached)
