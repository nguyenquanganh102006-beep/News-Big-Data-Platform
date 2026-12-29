"""Classify saved text into three scope labels, without article-page requests.

Input content may include RSS content or bodies saved by an earlier run. This
command never fetches new bodies and does not imply that all input is RSS-only.
"""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.local_orc import read_frame, write_frame
from news_platform.classification.classifier import VERSION
from news_platform.classification.run import filter_frame


def export_classification(frame, output):
    if "language" not in frame.columns or frame["language"].null_count():
        raise ValueError("Explicit configured language required on every RSS row")
    if (
        "article_key" not in frame.columns
        or frame["article_key"].null_count()
        or frame["article_key"].n_unique() != frame.height
    ):
        raise ValueError("Unique non-null article keys required")
    result = filter_frame(frame)
    labels = ("accident", "not_accident", "uncertain")
    counts = {label: result.filter(pl.col("accident_label") == label).height for label in labels}
    assert sum(counts.values()) == frame.height
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    write_frame(result, output / "classified.orc")
    for label in labels:
        write_frame(result.filter(pl.col("accident_label") == label), output / f"{label}.orc")
    report = {
        "version": VERSION,
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        "mode": "saved title/description/content; three scope labels; no priority gate",
        "rows": result.height,
        "counts": counts,
        "article_page_requests": 0,
        "output": str(output.resolve()),
        "limitations": "Rules evaluated against existing reviewed articles; not an independent held-out accuracy estimate.",
    }
    if "review_label" in result.columns:
        report["review_comparison"] = (
            result.filter(pl.col("review_label") != "not_manually_reviewed")
            .group_by("review_label", "accident_label")
            .len()
            .sort("review_label", "accident_label")
            .to_dicts()
        )
        write_frame(
            result.filter(
                (pl.col("review_label") == "road_report") & (pl.col("accident_label") != "accident")
            ),
            output / "reviewed_positive_disagreements.orc",
        )
    (output / "summary.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(
        json.dumps(
            export_classification(read_frame(args.input), args.output),
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
