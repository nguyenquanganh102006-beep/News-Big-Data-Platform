"""Independent English review ranking; embeddings are NOT truth labels.

Uses the already cached multilingual model to rank every saved English article,
including prefilter negatives. No downloads, HTTP, Bronze edits or Gold publish.
"""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import numpy as np
import polars as pl
from fastembed import TextEmbedding
from news_platform.common.local_orc import read_frame
from news_platform.config.events import DEFAULT_SEMANTIC_MODEL
from news_platform.preprocessing.article_normalization import clean_text

PROTOTYPES = [
    "Police report a road traffic accident. Two cars collided and people were injured.",
    "A pedestrian was struck while crossing the street. Emergency crews attended the scene.",
    "A cyclist was knocked off a bicycle after being hit by a vehicle.",
    "A motorcyclist lost control and fell. The rider was taken to hospital.",
    "A bus carrying passengers overturned and plunged into a ravine.",
    "A lorry jackknifed and blocked the motorway after a pileup.",
    "A car left the carriageway, hit a tree and ended up in a ditch.",
    "A truck ran over a person. The driver fled in a hit and run.",
    "A vehicle burst into flames while travelling on the highway.",
    "A falling tree crushed a car and injured the occupants.",
    "A train hit a car at a railway level crossing.",
    "A child was knocked down outside a school by a passing van.",
    "A rider skidded on a wet road and was thrown off a scooter.",
    "Several vehicles crashed into one another in a multi-vehicle collision.",
    "An ambulance rushed injured people to hospital after a serious road incident.",
    "A person was found lying in the street after being knocked down by a motorist.",
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        default=ROOT / "data/silver/prefilter/20261129T090040Z/screened.orc",
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    out = args.output or ROOT / "data_artifacts/english_screen_review" / datetime.now(
        timezone.utc
    ).strftime("%Y%m%dT%H%M%SZ")
    out.mkdir(parents=True, exist_ok=False)
    started = time.perf_counter()
    frame = read_frame(args.input).filter(pl.col("language") == "en")
    rows = []
    for r in frame.iter_rows(named=True):
        r["review_description"] = clean_text(r["description"])
        r["review_body"] = clean_text(r["content"])
        rows.append(r)
    # Ranking uses headline + RSS lead; complete raw text stays in the output for
    # later inspection. Truncation here cannot itself drop or relabel an article.
    texts = [r["title"] + ". " + (r["review_description"] or r["review_body"])[:700] for r in rows]
    encoder = TextEmbedding(
        model_name=DEFAULT_SEMANTIC_MODEL,
        cache_dir=str(ROOT / "data/models/fastembed"),
        threads=2,
        local_files_only=True,
    )
    anchors = np.asarray(list(encoder.embed(PROTOTYPES, batch_size=16)), dtype=np.float32)
    anchors /= np.maximum(np.linalg.norm(anchors, axis=1, keepdims=True), 1e-12)
    scores = []
    best = []
    for start in range(0, len(texts), 256):
        vectors = np.asarray(
            list(encoder.embed(texts[start : start + 256], batch_size=32)), dtype=np.float32
        )
        vectors /= np.maximum(np.linalg.norm(vectors, axis=1, keepdims=True), 1e-12)
        similarity = vectors @ anchors.T
        scores.extend(similarity.max(axis=1).tolist())
        best.extend(similarity.argmax(axis=1).tolist())
        print(f"Independent semantic audit {min(start + 256, len(texts))}/{len(texts)}", flush=True)
    ranked = (
        pl.DataFrame(rows, infer_schema_length=None)
        .with_columns(
            pl.Series("audit_similarity", scores),
            pl.Series("audit_prototype", [PROTOTYPES[i] for i in best]),
        )
        .sort("audit_similarity", descending=True)
        .with_row_index("audit_rank", offset=1)
    )
    ranked.write_parquet(out / "english_ranked.parquet")
    columns = [
        "audit_rank",
        "article_key",
        "source",
        "title",
        "link",
        "prefilter_keep",
        "prefilter_status",
        "audit_similarity",
        "review_description",
        "audit_prototype",
    ]
    ranked.select(columns).write_csv(out / "english_ranked.csv")
    ranked.filter(~pl.col("prefilter_keep")).select(columns).write_csv(out / "negatives_ranked.csv")
    report = {
        "input": str(args.input),
        "output": str(out),
        "english_articles": frame.height,
        "prefilter_kept": sum(r["prefilter_keep"] for r in rows),
        "prefilter_rejected": sum(not r["prefilter_keep"] for r in rows),
        "model": DEFAULT_SEMANTIC_MODEL,
        "ranking_input": "Headline and first 700 characters of RSS lead",
        "prototype_texts": PROTOTYPES,
        "elapsed_seconds": round(time.perf_counter() - started, 2),
        "warning": "Similarity is only a review priority score, not a probability, classifier or gold label.",
    }
    (out / "summary.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)


if __name__ == "__main__":
    main()
