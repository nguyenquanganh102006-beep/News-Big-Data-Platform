"""Offline equivalent of silver_rows(..., branch='stream'), before publishing."""
from functools import lru_cache
from pathlib import Path
import polars as pl
from a2 import metrics, processing
from preprocessors.content_dedup import RESULT_COLUMNS

@lru_cache(None)
def settings():
    import json
    return json.loads(Path("/work/a2-settings.json").read_bytes())


def extract(row):
    defaults = {"is_duplicate": False, "duplicate_status": "unchecked"}
    frame = pl.DataFrame([row]).with_columns(
        pl.col("pub_date").str.to_datetime(time_zone="UTC").alias("published_at"),
        *[pl.lit(defaults.get(k), dtype=v).alias(k) for k,v in RESULT_COLUMNS.items()])
    counters = metrics.Metrics(Path("/dev/null"))
    token = metrics._active.set(counters)
    try:
        result = processing.process_rows(frame, None, settings()[1], False, {}).with_columns(
            pl.col("normalized_url").alias("url"), pl.col("location_text").alias("location"),
            pl.col("evidence_json").alias("extraction_evidence"), pl.lit(settings()[0]).alias("processing_version"))
    finally:
        metrics._active.reset(token)
    return dict(row=result.row(0,named=True),stages={
        k:1000*counters.seconds[v] for k,v in (("filter","filtering"),("extract","extraction"))
        if v in counters.seconds})
