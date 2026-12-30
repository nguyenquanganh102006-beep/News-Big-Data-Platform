from copy import deepcopy
from datetime import date
import unittest

import pandas as pd

from news_platform.dashboard import merged
from news_platform.dashboard.data import filter_articles
from tests.unit.dashboard_mongo_fixture import dashboard, gold, publication, row


class DashboardTests(unittest.TestCase):
    def test_native_a2_serves_geography_without_materialized_dashboard_views(self):
        state = gold(row("a", country_method="text_context"))
        with publication(state):
            snapshot = merged.snapshot(merged.revisions(), "Canonical")
            self.assertEqual(snapshot["events"]["country"].tolist(), ["Vietnam"])
            self.assertEqual(snapshot["events"]["region"].tolist(), ["Hà Nội"])
            self.assertEqual(snapshot["events"]["languages"].tolist(), ["vi"])
            self.assertEqual(snapshot["articles"]["country"].tolist(), ["Vietnam"])
            self.assertNotIn("extraction_payload", snapshot["articles"])

    def test_only_current_dataset_and_preserves_historical_dates(self):
        state = gold(
            row("old", province=None, region=None, country=None, pub_date="2026-09-01T00:00:00Z"),
            row("new", province=None, region=None, country=None, pub_date="2026-11-10T00:00:00Z"),
        )
        with publication(state):
            snapshot = merged.snapshot(merged.revisions(), "Canonical")
            self.assertEqual(len(snapshot["articles"]), 2)
            self.assertEqual(len(snapshot["reviews"]), 2)
            app = dashboard().run()
            self.assertFalse(app.exception)
            self.assertEqual(app.metric[0].value, "0")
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

    def test_reader_preserves_database_and_rejects_uninitialized_gold(self):
        state = gold(row("a"), row("b", province=None, region=None, country=None))
        before = deepcopy(state)
        with publication(state):
            snapshot = merged.snapshot(merged.revisions(), "Canonical")
            self.assertEqual((len(snapshot["events"]), len(snapshot["reviews"])), (1, 1))
            self.assertEqual(snapshot["reviews"]["title"].iloc[0], row("b")["title"])
            self.assertEqual(before, state)
        with publication(None):
            with self.assertRaisesRegex(RuntimeError, "not initialized"):
                merged.revisions()

    def test_ui_filters_and_review_switch_without_data_changes(self):
        state = gold(row("a"), row("b", province=None, region=None, country=None))
        before = deepcopy(state)
        with publication(state):
            app = dashboard().run()
            self.assertFalse(app.exception)
            app.text_input[0].set_value("no-such-location").run()
            self.assertFalse(app.exception)
            self.assertEqual(app.metric[0].value, "0")
            app.text_input[0].set_value("").run()
            self.assertFalse(app.exception)
            self.assertEqual(app.metric[0].value, "1")
            app.segmented_control[0].set_value("Cần xác minh").run()
            self.assertFalse(app.exception)
            self.assertTrue(any("1 bài chờ" in c.value for c in app.caption))
        self.assertEqual(before, state)

    def test_ui_empty_dataset_has_no_exception(self):
        with publication(None):
            app = dashboard().run()
            self.assertFalse(app.exception)
            self.assertEqual(len(app.metric), 0)
            self.assertTrue(app.error)

    def test_event_without_representative_url_hidden_only_from_list(self):
        state = gold(row("a", link="https://simulation.invalid/a"))
        with publication(state):
            app = dashboard().run()
            app.segmented_control[0].set_value("Danh sách vụ tai nạn").run()
            self.assertFalse(app.exception)
            self.assertEqual(app.metric[0].value, "1")
            self.assertTrue(any(header.value.startswith("0 vụ") for header in app.subheader))
            self.assertFalse(app.selectbox)
