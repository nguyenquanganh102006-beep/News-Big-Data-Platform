"""Extract saved bilingual articles offline; coverage statistics are not accuracy."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.local_orc import read_frame, write_frame
from news_platform.extraction.accident import extract_frame


def run(input_path, output):
    frame = read_frame(input_path)
    if "language" not in frame.columns or frame["language"].null_count():
        raise ValueError("Each input must have its configured language")
    with patch(
        "requests.sessions.Session.request",
        side_effect=RuntimeError("Offline extraction cannot request pages"),
    ):
        result = extract_frame(frame)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    write_frame(result, output / "extracted.orc")
    fields = [
        "country",
        "region",
        "city",
        "province",
        "district",
        "ward",
        "road",
        "location_text",
        "incident_date",
        "incident_time_text",
        "vehicles",
        "incident_types",
        "fatalities",
        "injuries",
    ]
    available = {}
    for field in fields:
        available[field] = (
            result[field].list.len().gt(0).sum()
            if result[field].dtype.base_type() == pl.List
            else result[field].is_not_null().sum()
        )
    reasons = Counter(reason for flags in result["review_reasons"] for reason in flags)
    summary = {
        "rows": result.height,
        "input": str(Path(input_path).resolve()),
        "output": str(output.resolve()),
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        "article_page_requests": 0,
        "languages": result.group_by("language").len().to_dicts(),
        "available_fields": available,
        "review_reasons": dict(reasons),
        "limitations": [
            "Field availability measures coverage, not correctness.",
            "No missing value is imputed as zero. Approximate/conflicting counts require review.",
            "Input content may contain bodies saved previously; no new bodies were downloaded.",
            "International matching/Gold publication is not performed by this audit.",
        ],
    }
    (output / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    columns = [
        c
        for c in [
            "article_key",
            "source",
            "language",
            "title",
            "link",
            *fields,
            "review_reasons",
            "evidence_json",
        ]
        if c in result.columns
    ]
    view = result.select(columns)
    for col in view.columns:
        if view[col].dtype.base_type() == pl.List:
            view = view.with_columns(pl.col(col).list.join(" | ").alias(col))
    view.write_csv(output / "review.csv")
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(run(args.input, args.output), ensure_ascii=False, indent=2))
