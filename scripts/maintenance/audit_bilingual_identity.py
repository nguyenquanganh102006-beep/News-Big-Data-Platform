"""Offline audit of saved extraction: dedup + shared batch/stream matching.

Writes isolated audit databases, never live Gold or dashboard pointers.
Use --baseline to reconstruct the HEAD versions of only identity modules.
"""

import argparse
from dataclasses import replace
import json
from pathlib import Path
import subprocess
import sys
import time
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--no-embedding", action="store_true")
    parser.add_argument(
        "--production-stream",
        action="store_true",
        help="Also validate streaming radius=24 against batch radius=48",
    )
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    sys.path.insert(0, str(ROOT / "src"))
    if args.baseline:
        baseline = out / "baseline_modules" / "news_platform"
        baseline.mkdir(parents=True, exist_ok=True)
        (baseline / "__init__.py").write_text(
            f"__path__.append({str(ROOT / 'src' / 'news_platform')!r})\n", encoding="utf-8"
        )
        for package, names in {
            "matching": [
                "__init__",
                "adapter",
                "profile",
                "matching",
                "repository",
                "retrieval",
                "aggregation",
                "service",
                "similarity",
                "run",
                "locking",
                "cli",
            ],
            "preprocessing": ["__init__", "content_dedup", "utils"],
            "batch": ["__init__", "run", "repository"],
            "common": ["__init__", "projection"],
            "streaming": ["__init__", "repository"],
        }.items():
            for name in names:
                rel = f"src/news_platform/{package}/{name}.py"
                content = subprocess.check_output(["git", "show", f"HEAD:{rel}"], cwd=ROOT)
                if name == "__init__":
                    content = (
                        f"__path__.append({str(ROOT / 'src' / 'news_platform' / package)!r})\n".encode(
                            "utf-8"
                        )
                        + content
                    )
                dest = baseline / package / (name + ".py")
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(content)
        sys.path.insert(0, str(baseline.parent))
    import polars as pl
    from news_platform.common.local_orc import read_frame
    from news_platform.config import MatchConfig
    from news_platform.matching.adapter import json_text
    from news_platform.preprocessing.content_dedup import detect_duplicate_articles
    from news_platform.batch.run import run_batch
    from news_platform.common.projection import stream_projection
    import duckdb

    frames = []
    for language in ("en", "vi"):
        f = read_frame(
            ROOT / f"data/silver/extraction_full_review_20261129_release/{language}/extracted.orc"
        )
        if "pub_date" not in f.columns:
            f = f.with_columns(pl.col("published_at").alias("pub_date"))
        f = f.with_columns(pl.col("pub_date").cast(pl.String))
        if language == "vi":
            # Explicit manual source-conflict finding from the previous audit,
            # applied equally to before/after inputs; not a production ID rule.
            notes = json.loads(
                (
                    ROOT
                    / "data_artifacts/extraction_full_review_20261129/article_review_ledger.json"
                ).read_text(encoding="utf-8")
            )
            hold = [r["article_key"] for r in notes if r["manual_source_warning"]]
            f = f.with_columns(
                pl.when(pl.col("article_key").is_in(hold))
                .then(pl.col("review_reasons").list.concat(pl.lit(["source_content_conflict"])))
                .otherwise(pl.col("review_reasons"))
                .alias("review_reasons")
            )
        frames.append(f)
    frame = pl.concat(frames, how="diagonal_relaxed")
    started = time.perf_counter()
    with patch(
        "requests.sessions.Session.request",
        side_effect=RuntimeError("No article page requests during audit"),
    ):
        tagged = detect_duplicate_articles(frame)
    tagged.write_parquet(out / "deduplicated.parquet")
    duplicates = tagged.filter(pl.col("is_duplicate"))
    duplicates.select(
        "article_key", "title", "duplicate_of_article_key", "duplicate_similarity"
    ).write_csv(out / "duplicates.csv")
    retained = tagged.filter(~pl.col("is_duplicate"))
    paths = {}
    input_dir = out / "inputs"
    input_dir.mkdir()
    for source in sorted(retained["source"].unique().to_list()):
        path = input_dir / (str(len(paths)) + ".parquet")
        retained.filter(pl.col("source") == source).write_parquet(path)
        paths[source] = path
    config = MatchConfig(semantic_model=None) if args.no_embedding else MatchConfig()
    print(
        json.dumps(
            {
                "stage": "matching",
                "baseline": args.baseline,
                "rows": frame.height,
                "duplicates": duplicates.height,
            }
        ),
        flush=True,
    )
    with patch(
        "requests.sessions.Session.request", side_effect=RuntimeError("Offline saved-corpus audit")
    ):
        batch = run_batch(paths, out / "batch.duckdb", config=config)
        stream = stream_projection(
            paths,
            retained,
            out / "stream.duckdb",
            config=replace(config, radius_hours=24) if args.production_stream else config,
        )
        shared_stream = (
            stream_projection(paths, retained, out / "stream_shared.duckdb", config=config)
            if args.production_stream
            else stream
        )

    def read(db, prefix):
        with duckdb.connect(str(db), read_only=True) as connection:
            links = connection.execute(
                f"SELECT article_key,event_id,decision,score_details FROM {prefix}_event_articles ORDER BY article_key"
            ).fetchall()
            reviews = connection.execute(
                f"SELECT article_key,reasons,decision_details FROM {prefix}_match_reviews WHERE status='pending' ORDER BY article_key"
            ).fetchall()
            groups = {}
            for key, event, decision, details in links:
                groups.setdefault(event, []).append(key)
            assignments = {
                key: {
                    "decision": decision,
                    "members": sorted(groups[event]),
                    "details": json.loads(details),
                }
                for key, event, decision, details in links
            }
            assignments.update(
                {
                    key: {
                        "decision": "needs_review",
                        "reasons": json.loads(reasons),
                        "details": json.loads(details),
                    }
                    for key, reasons, details in reviews
                }
            )
            return assignments

    batch_decisions = read(out / "batch.duckdb", "canonical")
    stream_decisions = read(out / "stream.duckdb", "provisional")
    shared_decisions = (
        read(out / "stream_shared.duckdb", "provisional")
        if args.production_stream
        else stream_decisions
    )
    (out / "batch_decisions.json").write_text(json_text(batch_decisions), encoding="utf-8")
    (out / "stream_decisions.json").write_text(json_text(stream_decisions), encoding="utf-8")
    (out / "stream_shared_decisions.json").write_text(json_text(shared_decisions), encoding="utf-8")
    parity = {
        key: batch_decisions[key].get("members") == stream_decisions[key].get("members")
        and batch_decisions[key]["decision"] == stream_decisions[key]["decision"]
        for key in batch_decisions
    }
    result = {
        "input": frame.height,
        "duplicates": duplicates.height,
        "retained": retained.height,
        "duplicate_candidates_retained": tagged.filter(
            pl.col("duplicate_status") == "candidate"
        ).height
        if "duplicate_status" in tagged.columns
        else None,
        "baseline_head_modules": args.baseline,
        "embedding": config.semantic_model,
        "elapsed_seconds": time.perf_counter() - started,
        "batch": batch,
        "stream": stream,
        "batch_stream_same_decisions_and_groups": sum(parity.values()),
        "compared": len(parity),
        "stream_radius_hours": 24 if args.production_stream else config.radius_hours,
        "batch_radius_hours": config.radius_hours,
        "shared_stream": shared_stream,
        "shared_config_equal": sum(
            batch_decisions[k].get("members") == shared_decisions[k].get("members")
            and batch_decisions[k]["decision"] == shared_decisions[k]["decision"]
            for k in batch_decisions
        ),
        "article_page_requests": 0,
        "live_gold_published": False,
        "limitations": [
            "Counts measure behavior, not matching accuracy.",
            "Batch and streaming share logic; streaming candidate retrieval uses past anchors only.",
            "Partial manual extraction references are not ground-truth event clusters.",
        ],
    }
    (out / "summary.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(
        json.dumps(
            {k: v for k, v in result.items() if k not in ("batch", "stream")}, ensure_ascii=False
        ),
        flush=True,
    )


if __name__ == "__main__":
    main()
