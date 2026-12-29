"""Bounded-memory dedup for a year-long corpus, retaining ambiguous boundary copies.

TF-IDF is fitted per UTC day plus the preceding 24 hours. This changes IDF
weighting relative to a whole-corpus fit, so it is explicitly versioned. The
existing exact-copy and changed-fact guards remain mandatory. Boundary anchors
already discarded in an earlier partition become retained review candidates.
"""

from datetime import timedelta
import polars as pl
from .content_dedup import detect_duplicate_articles, _utc


def history_duplicates(frame, *, partition_threshold=75000, progress=None):
    if frame.height <= partition_threshold:
        return detect_duplicate_articles(frame)
    dated = frame.with_columns(
        pl.col("pub_date")
        .map_elements(_utc, return_dtype=pl.Datetime("us", "UTC"))
        .alias("pub_date")
    )
    dates = dated["pub_date"].to_list()
    days = sorted(
        {
            value.replace(hour=0, minute=0, second=0, microsecond=0)
            for value in dates
            if value is not None
        }
    )
    output = []
    seen = {}
    for index, day in enumerate(days, 1):
        if progress is not None and (index == 1 or index % 30 == 0):
            progress(index, len(days))
        end = day + timedelta(days=1)
        window = dated.filter(
            (pl.col("pub_date") >= day - timedelta(days=1)) & (pl.col("pub_date") < end)
        )
        tagged = detect_duplicate_articles(window)
        current = tagged.filter(pl.col("pub_date") >= day).sort(
            ["pub_date", "source", "article_key"]
        )
        rows = current.to_dicts()
        for row in rows:
            anchor = row.get("duplicate_of_article_key")
            if row["is_duplicate"] and seen.get(anchor, False):
                row.update(
                    is_duplicate=False,
                    duplicate_status="candidate",
                    duplicate_candidate_of_article_key=anchor,
                    duplicate_candidate_similarity=row["duplicate_similarity"],
                    duplicate_of_article_key=None,
                    duplicate_similarity=None,
                )
            seen[row["article_key"]] = row["is_duplicate"]
            row["duplicate_algorithm"] += "-daily-context-v1"
        if rows:
            output.append(pl.DataFrame(rows, schema=current.schema))
    undated = dated.filter(pl.col("pub_date").is_null())
    if undated.height:
        output.append(detect_duplicate_articles(undated))
    result = pl.concat(output, how="diagonal_relaxed")
    if (
        result.height != frame.height
        or result["article_key"].n_unique() != frame["article_key"].n_unique()
    ):
        raise ValueError("Partitioned dedup lost or repeated article keys")
    if progress is not None:
        progress(len(days), len(days))
    return result
