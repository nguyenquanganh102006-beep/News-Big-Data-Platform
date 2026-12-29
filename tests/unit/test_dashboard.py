from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pandas as pd
import polars as pl
from streamlit.testing.v1 import AppTest

from news_platform.dashboard.data import filter_articles, read_database, discover_datasets
from news_platform.batch.run import run_batch
from tests.unit.test_event_database import SCHEMA, row


class DashboardTests(unittest.TestCase):
    def test_native_a2_serves_geography_without_materialized_dashboard_views(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "input.parquet"
            database = root / "canonical.duckdb"
            pl.DataFrame([row("a")], schema=SCHEMA).with_columns(
                pl.lit("Vietnam").alias("country"),
                pl.lit("Hà Nội").alias("region"),
                pl.lit("vi").alias("language"),
                pl.lit("text_context").alias("country_method"),
            ).write_parquet(path)
            from news_platform.config import MatchConfig

            run_batch({"test": path}, database, config=MatchConfig(semantic_model=None))
            snapshot = read_database(database, lightweight=True)
            self.assertEqual(snapshot["events"]["country"].tolist(), ["Vietnam"])
            self.assertEqual(snapshot["events"]["region"].tolist(), ["Hà Nội"])
            self.assertEqual(snapshot["events"]["languages"].tolist(), ["vi"])
            self.assertEqual(snapshot["articles"]["country"].tolist(), ["Vietnam"])
            self.assertNotIn("extraction_payload", snapshot["articles"])

    def test_only_current_dataset_and_preserves_historical_dates(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            current = root / "dashboard_snapshots/current"
            current.mkdir(parents=True)
            (root / "diagnostics/old/data/silver/filtered").mkdir(parents=True)
            import json

            (root / "dashboard_current.json").write_text(
                json.dumps({"path": "dashboard_snapshots/current"})
            )
            datasets = discover_datasets(root)
            self.assertEqual(list(datasets.values()), [current.resolve()])
            pl.DataFrame(
                {
                    "title": ["Old article", "New article"],
                    "source": ["test"] * 2,
                    "accident_label": ["accident"] * 2,
                    "pub_date": ["2026-09-01T00:00:00Z", "2026-11-10T00:00:00Z"],
                }
            ).write_parquet(current / "articles.parquet")
            with patch("news_platform.config.DATA_DIR", str(root)):
                app = AppTest.from_file(
                    str(Path("src/news_platform/dashboard/app.py").resolve()), default_timeout=30
                ).run()
                self.assertFalse(app.exception)
                # Article-only datasets must not be represented as two accidents.
                self.assertEqual(len(app.metric), 0)
                self.assertFalse(any(s.label == "Bộ dữ liệu" for s in app.selectbox))

    def test_search_is_literal_and_dates_use_vietnam_timezone(self):
        frame = pd.DataFrame(
            {
                "title": ["Xe [1]", "Tin khác"],
                "source": ["one", "two"],
                "accident_label": ["accident", "not_accident"],
                "pub_date": ["2026-11-09T18:00:00Z", "2026-11-09T12:00:00Z"],
            }
        )
        result = filter_articles(
            frame, ["one"], ["accident"], "[1]", (date(2026, 11, 10), date(2026, 11, 10))
        )
        self.assertEqual(result["title"].tolist(), ["Xe [1]"])

    def test_reader_preserves_database_and_missing_file(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "test.parquet"
            pl.DataFrame([row("a"), row("b", province=None)], schema=SCHEMA).write_parquet(path)
            db = root / "canonical.duckdb"
            run_batch({"test": path}, db)
            before = db.read_bytes()
            snapshot = read_database(db)
            self.assertEqual((len(snapshot["events"]), len(snapshot["reviews"])), (1, 1))
            self.assertEqual(snapshot["reviews"]["title"].iloc[0], row("b")["title"])
            self.assertEqual(before, db.read_bytes())
            missing = root / "absent.duckdb"
            with self.assertRaises(FileNotFoundError):
                read_database(missing)
            self.assertFalse(missing.exists())

    def test_ui_filters_and_review_switch_without_data_changes(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            folder = root / "silver/filtered/test"
            folder.mkdir(parents=True)
            file = folder / "classified.parquet"
            pl.DataFrame(
                {
                    "title": ["Xe va chạm", "Chưa rõ"],
                    "source": ["test", "test"],
                    "accident_label": ["accident", "uncertain"],
                    "pub_date": ["2026-11-10T00:00:00Z"] * 2,
                    "description": ["Mô tả", "Mô tả"],
                }
            ).write_parquet(file)
            before = file.read_bytes()
            extracted = root / "extracted.parquet"
            pl.DataFrame([row("a"), row("b", province=None)], schema=SCHEMA).write_parquet(
                extracted
            )
            database = root / "gold/batch/canonical.duckdb"
            database.parent.mkdir(parents=True)
            run_batch({"test": extracted}, database)
            db_before = database.read_bytes()
            with patch("news_platform.config.DATA_DIR", str(root)):
                app = AppTest.from_file(
                    str(Path("src/news_platform/dashboard/app.py").resolve()), default_timeout=30
                ).run()
                self.assertFalse(app.exception)
                app.text_input[0].set_value("no-such-location").run()
                self.assertFalse(app.exception)
                self.assertEqual(app.metric[0].value, "0")
                app.text_input[0].set_value("").run()
                self.assertFalse(app.exception)
                self.assertEqual(app.metric[0].value, "1")
            self.assertEqual(before, file.read_bytes())
            self.assertEqual(db_before, database.read_bytes())

    def test_ui_empty_dataset_has_no_exception(self):
        with TemporaryDirectory() as tmp, patch("news_platform.config.DATA_DIR", tmp):
            app = AppTest.from_file(
                str(Path("src/news_platform/dashboard/app.py").resolve()), default_timeout=30
            ).run()
            self.assertFalse(app.exception)
            self.assertEqual(len(app.metric), 0)
            self.assertTrue(app.info)
