"""Consolidate explicit manual review labels, never model-derived truth labels."""

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.local_orc import read_frame, write_frame
from news_platform.classification.prefilter import VERSION, screen_frame


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reviews", type=Path, required=True)
    parser.add_argument("--clean", type=Path, required=True)
    args = parser.parse_args()
    p = args.reviews
    clean = screen_frame(read_frame(args.clean))
    evidence = []
    groups = [
        ("strong", "strong_queue", "strong_id"),
        ("weak", "weak_probe_queue", "weak_id"),
        ("semantic_negative", "semantic_negative_queue", "semantic_negative_id"),
        ("semantic_weak", "semantic_weak_queue", "semantic_weak_id"),
        ("vocabulary_negative", "negative_vocabulary_probe", "negative_probe_id"),
    ]
    for group, queue, id_column in groups:
        rows = pl.read_parquet(p / (queue + ".parquet"))
        labels = json.loads((p / (group + "_labels.json")).read_text(encoding="utf-8"))
        for row in rows.iter_rows(named=True):
            label = labels.get(str(row[id_column]))
            if not label:
                continue
            text = json.dumps(
                [row["title"], row["description"], row["content"]], ensure_ascii=False
            )
            evidence.append(
                {
                    "article_key": row["article_key"],
                    "review_title": row["title"],
                    "review_label": label["label"],
                    "review_basis": label["basis"],
                    "review_group": group,
                    "review_input_sha256": hashlib.sha256(text.encode()).hexdigest(),
                }
            )
    pl.DataFrame(evidence).write_parquet(p / "manual_review_evidence.parquet")
    priority = {
        "road_report": 6,
        "scope_review": 5,
        "needs_body": 4,
        "followup": 3,
        "comment": 2,
        "non_report": 1,
    }
    selected = {}
    titles = {r["article_key"]: r["title"] for r in clean.iter_rows(named=True)}
    for row in evidence:
        key = row["article_key"]
        # Never transfer a comment's label to the real parent article.
        if key not in titles or row["review_title"] != titles[key]:
            continue
        if (
            key not in selected
            or priority[row["review_label"]] > priority[selected[key]["review_label"]]
        ):
            selected[key] = row
    for override in json.loads((p / "manual_overrides.json").read_text(encoding="utf-8")):
        key = override["article_key"]
        if key not in titles:
            raise ValueError("Manual override missing from clean input: " + key)
        selected[key] = {
            "article_key": key,
            "review_title": titles[key],
            "review_label": override["label"],
            "review_basis": override["basis"],
            "review_group": "parent_restoration",
            "review_input_sha256": "",
        }
    classified = clean.join(
        pl.DataFrame(list(selected.values())), on="article_key", how="left"
    ).with_columns(pl.col("review_label").fill_null("not_manually_reviewed"))
    classified.write_parquet(p / "english_reviewed.parquet")
    write_frame(classified, args.clean.parent / "english_reviewed.orc")
    columns = [
        "article_key",
        "source",
        "title",
        "link",
        "prefilter_keep",
        "prefilter_status",
        "review_label",
        "review_basis",
        "review_group",
    ]
    classified.select(columns).write_csv(p / "english_reviewed.csv")
    confirmed = classified.filter(pl.col("review_label") == "road_report")
    confirmed.select(columns).write_csv(p / "confirmed_road_reports.csv")
    pending = classified.filter(pl.col("review_label").is_in(["needs_body", "scope_review"]))
    pending.select(columns).write_csv(p / "manual_pending.csv")
    old = pl.read_parquet(p / "review_queue.parquet")
    old_keep = dict(zip(old["article_key"].to_list(), old["prefilter_keep"].to_list()))
    rescued = confirmed.filter(
        pl.col("article_key").is_in([key for key, value in old_keep.items() if not value])
    )
    rescued.select(columns).write_csv(p / "confirmed_prefilter_misses_fixed.csv")
    regression = json.loads((p / "vietnamese_regression.json").read_text())
    report = {
        "prefilter_version": VERSION,
        "article_input": str(args.clean),
        "english_article_source_urls": classified.height,
        "sources_in_saved_article_snapshot": clean["source"].n_unique(),
        "prefilter_kept": int(classified["prefilter_keep"].sum()),
        "prefilter_keep_rate": float(classified["prefilter_keep"].mean()),
        "manually_confirmed_road_reports": confirmed.height,
        "confirmed_road_report_share_lower_bound": confirmed.height / classified.height,
        "manual_pending_body_or_scope": pending.height,
        "manual_reviewed_current_articles": len(selected),
        "manual_label_counts": dict(Counter(classified["review_label"].to_list())),
        "all_review_evidence_rows": len(evidence),
        "old_prefilter_confirmed_misses_found_and_fixed": rescued.height,
        "remaining_rejected_in_confirmed_english_reference": confirmed.filter(
            ~pl.col("prefilter_keep")
        ).height,
        "remaining_rejected_in_manual_pending": pending.filter(~pl.col("prefilter_keep")).height,
        "reviewed_silver_snapshot": str(args.clean.parent / "english_reviewed.orc"),
        "vietnamese_reference": regression,
        "rss_quality": {
            "original_source_url_records": old.height,
            "comment_titles_in_original_representatives": int(
                old["title"].str.starts_with("Comment on ").sum()
            ),
            "real_parent_articles_restored": 2,
            "comment_endpoints_replaced_or_disabled": 16,
            "configured_publishers_after_feed_repairs": 122,
            "configured_article_feeds_after_repairs": 204,
        },
        "semantic_audit": {
            "original_items_ranked": 7742,
            "negative_candidates_manually_inspected": 300,
            "other_weak_candidates_manually_inspected": 220,
            "ranking_is_not_a_probability_or_ground_truth": True,
        },
        "limitations": [
            "Article/URL counts, not unique physical accidents; syndicated reports can describe the same event.",
            "Confirmed share is a lower bound, not a finished population prevalence estimate.",
            "Not all English articles were manually adjudicated; unreviewed articles and missing bodies remain.",
            "Many non-report labels use headline and RSS lead only; targeted body evidence is stored separately.",
            "English retention on this reviewed set is a regression result after fixes, not independent held-out recall.",
            "Bronze and production Gold/dashboard pointers are unchanged.",
        ],
    }
    (p / "final_summary.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
