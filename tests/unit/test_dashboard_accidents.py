from datetime import date
import unittest

import pandas as pd

from news_platform.dashboard.accidents import event_metrics, filter_events
from news_platform.dashboard.article_links import representative_urls


class AccidentDashboardTests(unittest.TestCase):
    def test_link_prefers_member_anchor_then_valid_stable_fallback(self):
        links = [("a", "1"), ("a", "2"), ("b", "3"), ("b", "4"), ("c", "5")]
        urls = [
            ("1", "https://example.org/1"),
            ("2", "https://example.org/2"),
            ("3", "javascript:alert(1)"),
            ("4", "https://example.org/4"),
            ("5", None),
        ]
        self.assertEqual(
            representative_urls({"a": "2", "b": "3", "c": "2"}, links, urls),
            {"a": "https://example.org/2", "b": "https://example.org/4"},
        )

    def setUp(self):
        self.events = pd.DataFrame(
            {
                "event_id": ["a", "b", "c"],
                "province": ["Hà Nội", "Hà Nội", "Huế"],
                "article_count": [7, 3, 2],
                "total_fatalities": [2, None, 0],
                "total_injuries": [None, None, None],
                "first_published_at": ["2026-11-16T18:00:00Z", "2026-11-16T10:00:00Z", None],
            }
        )

    def test_counts_events_not_articles_and_preserves_unknown(self):
        metrics = event_metrics(self.events)
        self.assertEqual(metrics["events"], 3)
        self.assertEqual(metrics["total_fatalities"], 2)
        self.assertEqual(metrics["total_fatalities_known"], 2)
        self.assertTrue(pd.isna(metrics["total_injuries"]))

    def test_filter_local_first_publication_and_province(self):
        result = filter_events(
            self.events, ["Hà Nội"], dates=(date(2026, 11, 17), date(2026, 11, 17))
        )
        self.assertEqual(result["event_id"].tolist(), ["a"])
        self.assertEqual(len(self.events), 3)

    def test_literal_query_and_empty_selection(self):
        self.assertTrue(filter_events(self.events, query="[").empty)
        self.assertEqual(event_metrics(self.events.iloc[:0])["events"], 0)


if __name__ == "__main__":
    unittest.main()
