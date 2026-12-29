"""Offline audit of saved extraction: dedup + shared batch/stream matching.

Writes isolated ORC and JSON evidence, never live Gold or dashboard pointers.
Use --baseline to reconstruct the HEAD versions of only identity modules.
"""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
import time
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]


def audit_decisions(retained, hours, semantic_model, *, streaming=False):
    """Audit all retained extraction rows, including upstream holds sent to review."""
    from news_platform.common.gold import match
    from news_platform.matching.adapter import prepare_article
    from news_platform.matching.snapshot import SnapshotRepository

    repo = SnapshotRepository({})
    prepared = [prepare_article(row, row["article_key"]) for row in retained.iter_rows(named=True)]
    settings = {"semantic_model": semantic_model}
    if streaming:
        for article in sorted(
            prepared, key=lambda item: (item["published_at"], item["article_key"])
        ):
            match(repo, [article], hours, settings)
    else:
        match(repo, prepared, hours, settings)
    decisions = {
        key: dict(
            decision=link["decision"],
            members=sorted(repo.by_event[link["event_id"]]),
            details=json.loads(link["score_details"]),
        )
        for key, link in repo.links.items()
    }
    for key, review in repo.reviews.items():
        if review["status"] == "pending":
            decisions[key] = dict(
                decision="needs_review",
                reasons=json.loads(review["reasons"]),
                details=json.loads(review["decision_details"]),
            )
    counts = Counter(row["decision"] for row in decisions.values())
    return {name: counts[name] for name in ("new_event", "matched", "needs_review")}, decisions


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--no-embedding", action="store_true")
    parser.add_argument(
        "--production-stream",
        action="store_true",
        help="Also validate streaming with the production radius against the batch radius",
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
                "snapshot",
                "location",
                "identity_evidence",
                "retrieval",
                "aggregation",
                "service",
                "similarity",
            ],
            "preprocessing": ["__init__", "content_dedup", "utils"],
            "common": ["__init__", "gold"],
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
    from news_platform.common.local_orc import read_frame, write_frame
    from news_platform.common.config import BATCH_HOURS, STREAM_HOURS
    from news_platform.config import MatchConfig
    from news_platform.matching.adapter import json_text
    from news_platform.preprocessing.content_dedup import detect_duplicate_articles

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
    write_frame(tagged, out / "deduplicated.orc")
    duplicates = tagged.filter(pl.col("is_duplicate"))
    duplicates.select(
        "article_key", "title", "duplicate_of_article_key", "duplicate_similarity"
    ).write_csv(out / "duplicates.csv")
    retained = tagged.filter(~pl.col("is_duplicate"))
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
        stream_hours = STREAM_HOURS if args.production_stream else BATCH_HOURS
        batch, batch_decisions = audit_decisions(retained, BATCH_HOURS, config.semantic_model)
        stream, stream_decisions = audit_decisions(
            retained, stream_hours, config.semantic_model, streaming=True
        )
        shared_stream, shared_decisions = (
            audit_decisions(retained, BATCH_HOURS, config.semantic_model, streaming=True)
            if args.production_stream
            else (stream, stream_decisions)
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
        "stream_radius_hours": stream_hours,
        "batch_radius_hours": BATCH_HOURS,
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
