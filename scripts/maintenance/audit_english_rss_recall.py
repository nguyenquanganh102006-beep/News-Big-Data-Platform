"""RSS-only active review: scan every row, rank remaining rows, discard nothing.

The classifier is trained on the earlier explicit review labels ONLY to choose
what to read next. Its scores are not accident probabilities or final labels.
No network, body downloads, Gold changes or edits to previous review outputs.
"""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import numpy as np
import polars as pl
from sklearn.pipeline import FeatureUnion
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from news_platform.common.local_orc import read_frame
from news_platform.classification.prefilter import screen_frame
from news_platform.preprocessing.article_normalization import clean_text

ROAD = re.compile(
    r"\b(?:car(?:s)?|vehicle\w*|truck\w*|lorry|bus(?:es)?|van(?:s)?|"
    r"cyclist\w*|bicycl\w*|motorcycl\w*|bike\w*|pedestrian\w*|"
    r"driver\w*|rider\w*|scooter\w*|rickshaw\w*|suv\w*|jeep\w*|"
    r"road\w*|highway\w*|motorway\w*|freeway\w*|traffic|interstate|"
    r"guardrail|hydrant|bmw|toyota|honda|ford|dodge|mercedes)\b",
    re.I,
)
EVENT = re.compile(
    r"\b(?:crash\w*|colli\w*|hit(?:s|ting)?|struck|slam\w*|plow\w*|plough\w*|"
    r"roll\w*|flip\w*|skid\w*|ramm\w*|jack\w*|knock\w*|"
    r"kill\w*|dead|die[ds]?|injur\w*|hurt|trap\w*|rescu\w*|"
    r"run over|ran over|run down|lost control|overturn\w*|fire|flames|"
    r"falls? into|fell into|veered|swerved|mount(?:ed|s) (?:the )?(?:kerb|curb))\b",
    re.I,
)


def rss_text(row):
    title = clean_text(row.get("title"))
    description = clean_text(row.get("description"))
    content = clean_text(row.get("content"), paragraphs=True)
    return title, description, content


def passages(title, description, content):
    text = title + ". " + description + "\n" + content
    parts = [p.strip() for p in re.split(r"\n|(?<=[.!?])\s+", text) if p.strip()]
    matches = []
    for i, part in enumerate(parts):
        segment = part if ROAD.search(part) else ((parts[i - 1] + " " + part) if i else part)
        if ROAD.search(segment) and EVENT.search(part):
            impact = EVENT.search(segment)
            start = max(0, impact.start() - 200) if impact else 0
            matches.append(segment[start : start + 650])
    return matches


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=ROOT
        / "data_artifacts/english_screen_review/manual_20261129/english_reviewed.parquet",
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    out = args.output or ROOT / "data_artifacts/english_screen_review" / (
        "rss_deep_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    out.mkdir(parents=True, exist_ok=False)
    started = time.perf_counter()
    frame = screen_frame(read_frame(args.input))
    rows = frame.to_dicts()
    texts = []
    pairs = []
    evidence = []
    descriptions = []
    contents = []
    for row in rows:
        title, description, content = rss_text(row)
        # All RSS content participates; the headline has extra weight.
        texts.append(title + "\n" + title + "\n" + description + "\n" + content)
        matched = passages(title, description, content)
        pairs.append(len(matched))
        evidence.append("\n---\n".join(matched[:6]))
        descriptions.append(description)
        contents.append(content)
    features = FeatureUnion(
        [
            (
                "word",
                TfidfVectorizer(
                    ngram_range=(1, 2), min_df=2, max_features=100000, sublinear_tf=True
                ),
            ),
            (
                "char",
                TfidfVectorizer(
                    analyzer="char_wb",
                    ngram_range=(3, 5),
                    min_df=3,
                    max_features=120000,
                    sublinear_tf=True,
                ),
            ),
        ]
    )
    matrix = features.fit_transform(texts)
    train = np.asarray(
        [
            i
            for i, r in enumerate(rows)
            if r["review_label"] in ("road_report", "non_report", "followup")
        ]
    )
    labels = np.asarray([rows[i]["review_label"] == "road_report" for i in train], dtype=int)
    model = LogisticRegression(
        C=2, class_weight="balanced", solver="liblinear", max_iter=400, random_state=29
    )
    model.fit(matrix[train], labels)
    scores = model.predict_proba(matrix)[:, 1]
    scored = frame.with_columns(
        pl.Series("rss_ml_priority", scores),
        pl.Series("rss_pair_count", pairs),
        pl.Series("rss_pair_evidence", evidence),
        pl.Series("rss_description_text", descriptions),
        pl.Series("rss_content_text", contents),
    )
    scored.write_parquet(out / "rss_scored.parquet")
    remaining = scored.filter(
        pl.col("review_label").is_in(["not_manually_reviewed", "needs_body", "scope_review"])
    )
    ranked = remaining.sort("rss_ml_priority", descending=True).with_row_index("deep_id", offset=1)
    ranked.write_parquet(out / "remaining_ranked.parquet")
    ranked.select(
        "deep_id",
        "article_key",
        "source",
        "title",
        "link",
        "prefilter_keep",
        "rss_ml_priority",
        "rss_pair_count",
        "rss_description_text",
        "rss_pair_evidence",
    ).write_csv(out / "remaining_ranked.csv")
    report = {
        "mode": "RSS only; no HTTP or page body downloads",
        "rows_scanned": frame.height,
        "rows_ranked_for_further_review": ranked.height,
        "training_rows": len(train),
        "training_positive_rows": int(labels.sum()),
        "elapsed_seconds": round(time.perf_counter() - started, 2),
        "output": str(out),
        "warning": "Active review ranking, not an independently validated accident classifier. No labels or rejection decisions are inferred from scores.",
    }
    (out / "summary.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
