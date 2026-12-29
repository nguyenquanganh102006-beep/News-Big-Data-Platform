from pathlib import Path
from tempfile import NamedTemporaryFile

import polars as pl

from news_platform.config import (
    DEBUG,
    RSS_SOURCES,
    FILTERED_DATA_DIR,
    DEDUPLICATED_DATA_DIR,
    FILTER_SOURCES,
    FILTER_LABELS,
)
from .classifier import classify_article
from .body_fetch import enrich_candidate_bodies
from news_platform.preprocessing.content_dedup import run_content_dedup


def filter_frame(df: pl.DataFrame) -> pl.DataFrame:
    if "title" not in df.columns:
        raise ValueError("Silver input must contain a title column")
    df = df.drop(
        [
            c
            for c in df.columns
            if c.startswith("prefilter_")
            or c
            in ("rss_review_priority", "rss_final_keep", "english_scope_classification_required")
        ]
    )
    decisions = [
        classify_article(
            row["title"],
            row.get("description"),
            row.get("content"),
            language=row.get("language", "vi"),
            link=row.get("link") or row.get("url"),
        )
        for row in df.iter_rows(named=True)
    ]
    return df.with_columns(
        [
            pl.Series(column, [getattr(d, field) for d in decisions], dtype=pl.String)
            for column, field in (
                ("accident_label", "label"),
                ("filter_reason", "reason"),
                ("filter_evidence", "evidence"),
                ("filter_version", "version"),
            )
        ]
    )


def write_parquet_atomic(df: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".parquet", delete=False) as tmp:
        temporary = Path(tmp.name)
    try:
        df.write_parquet(temporary)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def filter_silver_file(input_path: Path, output_dir: Path) -> dict[str, int]:
    frame = pl.read_parquet(input_path)
    if "is_duplicate" in frame.columns:
        frame = frame.filter(~pl.col("is_duplicate").fill_null(False))
    # The RSS lead gives a cheap first pass. Fetch full text only for articles
    # that may be accidents, then make the final decision with that text.
    preliminary = filter_frame(frame)
    enriched = enrich_candidate_bodies(preliminary, output_dir / "body_cache.parquet")
    classified = filter_frame(enriched)
    # A video page with no article text cannot supply evidence for event matching.
    # Keep it separate from news that is actually unrelated to accidents.
    if "body_fetch_status" in classified.columns:
        video_without_body = pl.col("body_fetch_status").is_in(
            ["video_without_body", "cached_video_without_body"]
        )
        classified = classified.with_columns(
            pl.when(video_without_body)
            .then(pl.lit("skipped_video"))
            .otherwise(pl.col("accident_label"))
            .alias("accident_label"),
            pl.when(video_without_body)
            .then(pl.lit("video_without_body"))
            .otherwise(pl.col("filter_reason"))
            .alias("filter_reason"),
        )
    partitions = {
        label: classified.filter(pl.col("accident_label") == label) for label in FILTER_LABELS
    }
    write_parquet_atomic(classified, output_dir / "classified.parquet")
    for label, frame in partitions.items():
        write_parquet_atomic(frame, output_dir / f"{label}.parquet")
    return {"input": classified.height, **{label: df.height for label, df in partitions.items()}}


def run_filters() -> None:
    # Validate all required inputs before producing deduplicated/filter outputs.
    for source in FILTER_SOURCES:
        path = Path(RSS_SOURCES[source]["silver_save_path"])
        if not path.is_file():
            raise FileNotFoundError(f"Missing Silver: {path}. Run preprocessors first.")
    dedup_stats = run_content_dedup()
    if DEBUG:
        print(
            "[Content dedup] "
            + ", ".join(f"{key}={dedup_stats[key]}" for key in ("input", "duplicates", "retained"))
        )
    for source in FILTER_SOURCES:
        counts = filter_silver_file(
            Path(DEDUPLICATED_DATA_DIR) / f"{source}.parquet", Path(FILTERED_DATA_DIR) / source
        )
        if DEBUG:
            print(
                f"[Filter] source={source}, "
                + ", ".join(f"{key}={value}" for key, value in counts.items())
            )


if __name__ == "__main__":
    run_filters()
