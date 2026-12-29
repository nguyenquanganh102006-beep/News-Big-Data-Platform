"""Run the local ORC maintenance stages explicitly, independent of live A2."""

import os

from news_platform.config import (
    DATA_BRONZE_DIR,
    DATA_SILVER_DIR,
    FILTERED_DATA_DIR,
    EXTRACT_OUTPUT_DIR,
)
from news_platform.ingestion.run import run_crawlers
from news_platform.preprocessing.run import run_preprocessors
from news_platform.classification.run import run_filters
from news_platform.extraction.run import run_extractors
from news_platform.matching.run import run_events


def run_pipeline(step: int = 0, event_config=None) -> None:
    """Run one numbered local stage, or all five in order when step is zero."""
    stages = (run_crawlers, run_preprocessors, run_filters, run_extractors, run_events)
    if step not in range(len(stages) + 1):
        raise ValueError("step must be between 0 and 5")
    for directory in (DATA_BRONZE_DIR, DATA_SILVER_DIR, FILTERED_DATA_DIR, EXTRACT_OUTPUT_DIR):
        os.makedirs(directory, exist_ok=True)
    for number, stage in enumerate(stages, 1):
        if step in (0, number):
            if number == 5 and event_config is not None:
                stage(config=event_config)
            else:
                stage()
