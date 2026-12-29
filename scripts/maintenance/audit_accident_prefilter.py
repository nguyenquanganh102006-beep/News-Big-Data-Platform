"""Offline bilingual screening audit. No network, Bronze edits or Gold publish.

Run: .venv/Scripts/python.exe -m scripts.maintenance.audit_accident_prefilter
Writes all screened rows, candidates, negatives and review samples separately.
Historical labels are evaluation evidence only; the screen never reads them.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.bronze_layout import original_path, source_files
from news_platform.common.local_files import input_path_for
from news_platform.common.local_orc import read_frame, write_frame
from news_platform.config.crawlers import RSS_SOURCES
from news_platform.classification.prefilter import VERSION, screen_article
from news_platform.preprocessing.utils import dedup_normalize_article_url, dedup_make_article_key

REVIEW = ROOT / "data_artifacts/filter_review_20261117/full_review/reviewed_classified.parquet"


def input_files():
    pointer = ROOT / "data_artifacts/a2/current.json"
    if pointer.exists():
        catalog = Path(json.loads(pointer.read_text(encoding="utf-8"))["silver"]) / "catalog.orc"
        catalog = input_path_for(catalog)
        if catalog.exists():
            yield catalog, None, "vi"
    for source, config in RSS_SOURCES.items():
        for path in source_files(Path(config["bronze_dir"]).parent, source):
            yield path, source, config["language"]
    for path in source_files(ROOT / "data/bronze", "english/rss"):
        yield path, original_path(path).stem, "en"


def normalized_row(row, source, language):
    source = source or row.get("source") or row.get("source_domain")
    url = row.get("link") or row.get("url") or ""
    normalized = dedup_normalize_article_url(url)
    identity = (
        normalized
        or hashlib.sha256(json.dumps(row, default=str, sort_keys=True).encode()).hexdigest()
    )
    return {
        "article_key": row.get("article_key") or dedup_make_article_key(source, identity),
        "source": source,
        "language": language,
        "link": url,
        "normalized_url": normalized,
        "title": row.get("title") or "",
        "description": row.get("description") or row.get("summary") or "",
        "content": row.get("content") or row.get("body") or "",
        "published_at": str(row.get("pub_date") or row.get("published_at") or ""),
    }


def screened(row):
    d = screen_article(
        row["title"], row["description"], row["content"], language=row["language"], link=row["link"]
    )
    return {
        **row,
        **{
            "prefilter_" + key: getattr(d, key)
            for key in ("keep", "status", "reason", "evidence", "version")
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    run = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = args.output or ROOT / "data/silver/prefilter" / run
    out.mkdir(parents=True, exist_ok=False)
    started = time.perf_counter()
    records = {}
    manifest = []
    snapshots = 0
    for path, source, language in input_files():
        frame = read_frame(path)
        manifest.append(
            {
                "path": str(path),
                "rows": frame.height,
                "bytes": path.stat().st_size,
                "mtime_ns": path.stat().st_mtime_ns,
            }
        )
        for raw in frame.iter_rows(named=True):
            row = screened(normalized_row(raw, source, language))
            snapshots += 1
            if snapshots % 10000 == 0:
                print(
                    f"Screened {snapshots:,} snapshots / {len(records):,} unique source-URLs",
                    flush=True,
                )
            key = (row["source"], row["normalized_url"] or row["article_key"])
            old = records.get(key)
            if old:
                # Keep any positive snapshot and its actual evidence. A shorter
                # later RSS snapshot must not erase an earlier detailed report.
                score = lambda r: (r["prefilter_keep"], len(r["content"]), len(r["description"]))
                versions = old["versions_seen"] + 1
                signaled = old["versions_with_signals"] + int(row["prefilter_keep"])
                if score(old) > score(row):
                    row = old
            else:
                versions = 1
                signaled = int(row["prefilter_keep"])
            row.update(versions_seen=versions, versions_with_signals=signaled)
            records[key] = row
        if len(manifest) % 50 == 0:
            print(
                f"Screened {snapshots:,} snapshots / {len(records):,} unique source-URLs",
                flush=True,
            )
    frame = pl.DataFrame(list(records.values()), infer_schema_length=None)
    write_frame(frame, out / "screened.orc")
    kept = frame.filter(pl.col("prefilter_keep"))
    negatives = frame.filter(~pl.col("prefilter_keep"))
    write_frame(kept, out / "candidates.orc")
    write_frame(negatives, out / "no_signal.orc")
    brief = [
        "language",
        "source",
        "title",
        "link",
        "prefilter_status",
        "prefilter_reason",
        "prefilter_evidence",
    ]
    kept.select(brief).write_csv(out / "candidates.csv")
    samples = []
    for language in ("vi", "en"):
        group = negatives.filter(pl.col("language") == language)
        samples.append(group.sample(n=min(150, group.height), seed=29))
    pl.concat(samples).select(brief + ["description"]).write_csv(out / "negative_review_sample.csv")
    evaluation = {}
    if REVIEW.exists():
        reviewed = pl.read_parquet(REVIEW)
        misses = []
        for label in ("accident", "uncertain"):
            subset = reviewed.filter(pl.col("accident_label") == label)
            rejected = []
            for raw in subset.iter_rows(named=True):
                row = screened(normalized_row(raw, None, "vi"))
                if not row["prefilter_keep"]:
                    rejected.append(row)
            evaluation[label] = {
                "reference_articles": subset.height,
                "kept": subset.height - len(rejected),
                "missed": len(rejected),
                "retention": (subset.height - len(rejected)) / subset.height
                if subset.height
                else None,
            }
            misses.extend(rejected)
        if misses:
            write_frame(
                pl.DataFrame(misses, infer_schema_length=None), out / "reference_misses.orc"
            )
    report = {
        "version": VERSION,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_snapshot_rows": snapshots,
        "unique_source_urls": frame.height,
        "candidates": kept.height,
        "no_signal": negatives.height,
        "counts": frame.group_by("language", "prefilter_status")
        .len()
        .sort("language", "prefilter_status")
        .to_dicts(),
        "sources": frame.group_by("language")
        .agg(pl.col("source").n_unique().alias("sources"))
        .to_dicts(),
        "historical_reference": evaluation,
        "elapsed_seconds": round(time.perf_counter() - started, 2),
        "output": str(out),
        "limitations": [
            "Candidate screening, not confirmed accidents or extracted events.",
            "English RSS is not manually labelled; no English recall estimate is claimed.",
            "No-signal is reversible; Bronze and all audit rows are preserved.",
            "Historical reference was previously reviewed, not a new independent held-out test.",
            "Candidates include follow-ups, non-road incidents and weak signals for downstream scope checking.",
        ],
    }
    (out / "summary.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (out / "input_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
