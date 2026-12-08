"""Executor-side reuse of the real row business pipeline after GLOBAL dedup.

Global TF-IDF and event matching remain at the driver. This is a hybrid Spark
adapter, not a claim that sklearn/embedding/matching became distributed.
"""
import json
from pathlib import Path
import tempfile

REQUIRED_TAGS={'is_duplicate','duplicate_of_article_key','duplicate_algorithm','duplicate_status'}


def process_partition(iterator,annotations,review_path,stamp):
    import polars as pl
    import a2.processing as processing
    items=[json.loads(value) for value in iterator]
    if not items:return
    frame=pl.DataFrame(items,infer_schema_length=None)
    if not REQUIRED_TAGS<=set(frame.columns):raise ValueError('Spark task requires globally deduplicated input, not raw partitions')
    previous_dedup,previous_version,previous_review=processing.history_duplicates,processing.version,processing.REVIEW
    try:
        # Driver already applied the SAME production history_duplicates to the
        # complete catalog. Repeating it per partition would change semantics.
        processing.history_duplicates=lambda value:value
        processing.version=lambda:stamp
        processing.REVIEW=Path(review_path)
        with tempfile.TemporaryDirectory(prefix='role-spark-row-') as directory:
            prepared,_=processing.prepare(frame,Path(directory),annotations=annotations,enrich=False)
            from events.adapter import json_text
            for row in prepared.iter_rows(named=True):yield json_text(row)
    finally:
        processing.history_duplicates=previous_dedup
        processing.version=previous_version
        processing.REVIEW=previous_review
