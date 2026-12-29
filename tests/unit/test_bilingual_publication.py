from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest
from unittest.mock import patch

import polars as pl
from streamlit.testing.v1 import AppTest

from news_platform.batch.run import run_batch
from news_platform.config import MatchConfig
from news_platform.dashboard.bilingual import enrich_gold, selected_value, activate, digest
from news_platform.dashboard.data import read_database, review_category, discover_databases
from news_platform.dashboard.accidents import filter_events, event_metrics


def record(key, **changes):
    row = dict(
        article_key=key,
        source="test",
        link="https://example.com/" + key,
        title="Two injured in crash on Main Street",
        description="Two people injured in Springfield, Illinois.",
        pub_date="2026-09-01T12:00:00Z",
        province=None,
        country="United States",
        region="Illinois",
        city="Springfield",
        road="Main Street",
        language="en",
        incident_date="2026-09-01",
        vehicles=["ô tô"],
        fatalities=None,
        injuries=2,
        accident_label="accident",
        review_reasons=[],
    )
    row.update(changes)
    return row


class BilingualPublicationTests(unittest.TestCase):
    def build(self, root):
        path = root / "input.parquet"
        pl.DataFrame(
            [
                record("a"),
                record("b", country=None, region=None, city=None, accident_label="uncertain"),
            ]
        ).write_parquet(path)
        db = root / "gold/batch/canonical.duckdb"
        db.parent.mkdir(parents=True)
        run_batch({"test": path}, db, config=MatchConfig(semantic_model=None))
        enrich_gold(db, "canonical_")
        return db

    def test_selected_geography_never_invents_unknown_or_conflicting_values(self):
        self.assertIsNone(selected_value({}, "country"))
        self.assertIsNone(
            selected_value({"country": [{"value": "Canada", "selected": False}]}, "country")
        )
        self.assertEqual(
            selected_value({"country": [{"value": "India", "selected": True}]}, "country"), "India"
        )
        self.assertIsNone(
            selected_value(
                {
                    "country": [
                        {"value": "India", "selected": True},
                        {"value": "Canada", "selected": True},
                    ]
                },
                "country",
            )
        )

    def test_gold_reader_exposes_foreign_geography_and_preserves_null_casualties(self):
        with TemporaryDirectory() as temp:
            db = self.build(Path(temp))
            before = digest(db)
            snapshot = read_database(db)
            self.assertIn("batch/canonical.duckdb", discover_databases(Path(temp)))
            events = snapshot["events"]
            self.assertEqual(len(events), 1)
            self.assertEqual(events["country"].iloc[0], "United States")
            self.assertIn("Illinois", events["area_label"].iloc[0])
            self.assertEqual(events["languages"].iloc[0], "en")
            self.assertTrue(events["province"].isna().all())
            self.assertEqual(event_metrics(events)["events"], 1)
            self.assertEqual(
                len(filter_events(events, countries=["United States"], languages=["en"])), 1
            )
            self.assertTrue(filter_events(events, languages=["vi"]).empty)
            self.assertEqual(snapshot["reviews"]["review_category"].iloc[0], "uncertain_scope")
            self.assertEqual(before, digest(db))

    def test_scope_and_matching_review_categories_remain_separate(self):
        self.assertEqual(review_category('["country_missing"]'), "matching")
        self.assertEqual(review_category('["upstream_scope_uncertain"]'), "uncertain_scope")
        self.assertEqual(review_category('["upstream_scope_excluded"]'), "outside_scope")

    def test_activation_rejects_unvalidated_snapshot_and_keeps_old_pointer(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            old = root / "dashboard_current.json"
            old.write_text('{"path":"previous"}')
            stage = root / "staged.json"
            stage.write_text(json.dumps({"path": "next", "validation": {"ready": False}}))
            with self.assertRaises(ValueError):
                activate(stage, root)
            self.assertEqual(json.loads(old.read_text())["path"], "previous")

    def test_international_dashboard_renders_all_history_and_scope_review(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            self.build(root)
            pl.DataFrame([record("a"), record("b", accident_label="uncertain")]).write_parquet(
                root / "articles.parquet"
            )
            with patch("news_platform.config.DATA_DIR", str(root)):
                app = AppTest.from_file(
                    str(Path("src/news_platform/dashboard/app.py").resolve()), default_timeout=30
                ).run()
                self.assertFalse(app.exception)
                totals = [m.value for m in app.metric if m.label == "Vụ tai nạn đã ghi nhận"]
                self.assertEqual(totals, ["1", "0"])  # All days, then today.
                self.assertEqual(next(m.value for m in app.metric if m.label == "Quốc gia"), "1")
                self.assertEqual(next(m.value for m in app.metric if m.label == "Tỉnh / bang"), "1")
                self.assertTrue(any(v.label == "Quốc gia" for v in app.multiselect))
                language = next(v for v in app.multiselect if v.label == "Ngôn ngữ nguồn tin")
                language.set_value(["vi"]).run()
                self.assertFalse(app.exception)
                self.assertEqual(app.metric[0].value, "0")


if __name__ == "__main__":
    unittest.main()
