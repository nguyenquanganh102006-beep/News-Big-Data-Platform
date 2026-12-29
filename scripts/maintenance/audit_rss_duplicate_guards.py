"""Before/after duplicate audit of the frozen 28,248-article RSS corpus.

Only saved title/description metadata is read; this deliberately does not
equate an RSS duplicate decision with equality of unseen article bodies.
"""

import gc
import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.local_orc import read_frame
from news_platform.preprocessing.content_dedup import detect_duplicate_articles


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resume-optimized", action="store_true")
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--reference", type=Path, help="Frozen previous decisions on the identical RSS input"
    )
    args = parser.parse_args()
    out = args.output or ROOT / "data_artifacts/bilingual_identity_20261129/rss_corpus"
    out.mkdir(parents=True, exist_ok=args.resume_optimized)
    en = read_frame(ROOT / "data/silver/english_scope_recall_20261129_final_checked/classified.orc")
    vi = pl.read_parquet(
        ROOT / "data_artifacts/filter_review_20261117/full_review/reviewed_classified.parquet"
    )
    fields = ["article_key", "source", "language", "title", "description", "pub_date"]
    en = en.with_columns(pl.col("published_at").alias("pub_date")).select(fields)
    vi = vi.with_columns(pl.lit("vi").alias("language"), pl.col("pub_date").cast(pl.String)).select(
        fields
    )
    frame = pl.concat([en, vi], how="diagonal_relaxed")
    code = subprocess.check_output(
        ["git", "show", "HEAD:src/news_platform/preprocessing/content_dedup.py"], cwd=ROOT
    )
    baseline = out / "baseline_dedup.py"
    baseline.write_bytes(code)
    spec = importlib.util.spec_from_file_location(
        "news_platform.preprocessing._baseline_duplicate_audit", baseline
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    summary = {
        "input": frame.height,
        "languages": frame.group_by("language").len().to_dicts(),
        "article_page_requests": 0,
        "live_data_published": False,
        "mode": "Saved RSS title/description only; bodies deliberately excluded.",
    }
    if args.resume_optimized or args.reference:
        cached = pl.read_parquet(args.reference or out / "baseline.parquet")
        if not cached.select(fields).equals(frame):
            raise ValueError("Input changed since baseline; refusing resume")
        if args.reference:
            cached.write_parquet(out / "baseline.parquet")
        summary["baseline"] = {
            "duplicates": cached["is_duplicate"].sum(),
            "retained": cached.height - cached["is_duplicate"].sum(),
            "seconds": None,
            "reference": str(args.reference) if args.reference else "completed HEAD baseline stage",
        }
    for name, function in [
        ("baseline", module.detect_duplicate_articles),
        ("optimized", detect_duplicate_articles),
    ]:
        if (args.resume_optimized or args.reference) and name == "baseline":
            continue
        start = time.perf_counter()
        result = function(frame)
        result.write_parquet(out / (name + ".parquet"))
        duplicates = result.filter(pl.col("is_duplicate"))
        duplicates.select(
            "article_key",
            "source",
            "language",
            "title",
            "duplicate_of_article_key",
            "duplicate_similarity",
        ).write_csv(out / (name + "_duplicates.csv"))
        summary[name] = {
            "duplicates": duplicates.height,
            "retained": result.height - duplicates.height,
            "seconds": time.perf_counter() - start,
        }
        if "duplicate_status" in result.columns:
            candidates = result.filter(pl.col("duplicate_status") == "candidate")
            candidates.select(
                "article_key",
                "source",
                "language",
                "title",
                "description",
                "duplicate_candidate_of_article_key",
                "duplicate_candidate_similarity",
            ).write_csv(out / "candidates_retained.csv")
            summary[name]["candidates_retained"] = candidates.height
        print(json.dumps({name: summary[name]}), flush=True)
        del result, duplicates
        gc.collect()
    before = pl.read_parquet(out / "baseline.parquet").filter(pl.col("is_duplicate"))
    after = pl.read_parquet(out / "optimized.parquet").filter(pl.col("is_duplicate"))
    restored = before.filter(~pl.col("article_key").is_in(after["article_key"].implode()))
    newly_detected = after.filter(~pl.col("article_key").is_in(before["article_key"].implode()))
    newly_detected.select(
        "article_key", "title", "description", "duplicate_of_article_key", "duplicate_similarity"
    ).write_csv(out / "newly_detected_duplicates.csv")
    restored.select(
        "article_key",
        "source",
        "language",
        "title",
        "description",
        "duplicate_of_article_key",
        "duplicate_similarity",
    ).write_csv(out / "previously_suppressed_now_retained.csv")
    summary["previously_suppressed_now_retained"] = restored.height
    summary["newly_detected_duplicates"] = newly_detected.height
    summary["limitations"] = [
        "This is an RSS-level audit, not proof that unseen article bodies are duplicates.",
        "Retained updates go on to scope filtering/extraction/event matching.",
        "Duplicate counts are behavior measurements, not precision or recall labels.",
    ]
    (out / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
