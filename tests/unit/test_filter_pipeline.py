from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import polars as pl
from polars.testing import assert_frame_equal

from news_platform.common.local_orc import read_frame
from news_platform.classification.run import filter_frame, filter_silver_file
from scripts.maintenance.local_pipeline import run_pipeline


class FilterPipelineTests(unittest.TestCase):
    def test_outputs_partition_history_without_modifying_silver(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp, "silver.parquet")
            original = pl.DataFrame(
                {
                    "article_key": ["a", "b", "c"],
                    "title": ["Ô tô tông xe máy", "Khai trương bến xe", "Xe tải bốc cháy"],
                    "description": [None, None, None],
                }
            )
            original.write_parquet(path)
            contents = path.read_bytes()
            output = Path(tmp, "filtered")
            expected = {
                "input": 3,
                "accident": 1,
                "not_accident": 1,
                "uncertain": 1,
                "skipped_video": 0,
            }
            self.assertEqual(filter_silver_file(path, output), expected)
            self.assertEqual(filter_silver_file(path, output), expected)
            self.assertEqual(path.read_bytes(), contents)
            self.assertEqual(read_frame(output / "accident.orc")["article_key"].to_list(), ["a"])
            self.assertEqual(read_frame(output / "classified.orc").height, 3)
            assert_frame_equal(pl.read_parquet(path), original)

    def test_empty_input_and_missing_description(self):
        self.assertEqual(
            filter_frame(pl.DataFrame({"title": pl.Series([], dtype=pl.String)})).height, 0
        )
        self.assertEqual(
            filter_frame(pl.DataFrame({"title": [None]}))["accident_label"][0], "uncertain"
        )
        with self.assertRaises(ValueError):
            filter_frame(pl.DataFrame({"link": ["example"]}))

    def test_steps_run_only_requested_stage_and_reject_invalid_step(self):
        with (
            patch("scripts.maintenance.local_pipeline.os.makedirs") as mkdir,
            patch("scripts.maintenance.local_pipeline.run_crawlers") as crawl,
            patch("scripts.maintenance.local_pipeline.run_preprocessors") as preprocess,
            patch("scripts.maintenance.local_pipeline.run_filters") as filtering,
            patch("scripts.maintenance.local_pipeline.run_extractors") as extracting,
            patch("scripts.maintenance.local_pipeline.run_events") as events,
        ):
            for step, expected in (
                (0, (1, 1, 1, 1, 1)),
                (1, (1, 0, 0, 0, 0)),
                (2, (0, 1, 0, 0, 0)),
                (3, (0, 0, 1, 0, 0)),
                (4, (0, 0, 0, 1, 0)),
                (5, (0, 0, 0, 0, 1)),
            ):
                with self.subTest(step=step):
                    crawl.reset_mock()
                    preprocess.reset_mock()
                    filtering.reset_mock()
                    extracting.reset_mock()
                    events.reset_mock()
                    run_pipeline(step=step)
                    self.assertEqual(
                        (
                            crawl.call_count,
                            preprocess.call_count,
                            filtering.call_count,
                            extracting.call_count,
                            events.call_count,
                        ),
                        expected,
                    )
            self.assertEqual(mkdir.call_count, 24)
            with self.assertRaises(ValueError):
                run_pipeline(step=6)

    def test_pipeline_order_and_failure(self):
        order = []
        with (
            patch(
                "scripts.maintenance.local_pipeline.run_crawlers",
                side_effect=lambda: order.append("crawl"),
            ),
            patch(
                "scripts.maintenance.local_pipeline.run_preprocessors",
                side_effect=lambda: order.append("preprocess"),
            ),
            patch(
                "scripts.maintenance.local_pipeline.run_filters",
                side_effect=lambda: order.append("filter"),
            ),
            patch(
                "scripts.maintenance.local_pipeline.run_extractors",
                side_effect=lambda: order.append("extract"),
            ),
            patch(
                "scripts.maintenance.local_pipeline.run_events",
                side_effect=lambda: order.append("events"),
            ),
        ):
            run_pipeline()
            self.assertEqual(order, ["crawl", "preprocess", "filter", "extract", "events"])
            order.clear()
            run_pipeline(step=2)
            self.assertEqual(order, ["preprocess"])
        with (
            patch(
                "scripts.maintenance.local_pipeline.run_crawlers",
                side_effect=RuntimeError("failed"),
            ),
            patch("scripts.maintenance.local_pipeline.run_filters") as filtering,
            patch("scripts.maintenance.local_pipeline.run_extractors") as extracting,
            patch("scripts.maintenance.local_pipeline.run_events") as events,
        ):
            with self.assertRaises(RuntimeError):
                run_pipeline()
            filtering.assert_not_called()
            extracting.assert_not_called()
            events.assert_not_called()

    def test_extraction_failure_does_not_write_events(self):
        with (
            patch("scripts.maintenance.local_pipeline.run_crawlers"),
            patch("scripts.maintenance.local_pipeline.run_preprocessors"),
            patch("scripts.maintenance.local_pipeline.run_filters"),
            patch(
                "scripts.maintenance.local_pipeline.run_extractors",
                side_effect=RuntimeError("extract failed"),
            ),
            patch("scripts.maintenance.local_pipeline.run_events") as events,
        ):
            with self.assertRaisesRegex(RuntimeError, "extract failed"):
                run_pipeline()
            events.assert_not_called()
