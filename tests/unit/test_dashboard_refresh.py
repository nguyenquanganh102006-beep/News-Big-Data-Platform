from datetime import date
import unittest
import pandas as pd
from news_platform.dashboard.data import locality_label
from news_platform.dashboard.accidents import event_metrics
from news_platform.dashboard.statistics import recent_year_events
from news_platform.extraction.english import casualty_mentions
from news_platform.extraction.accident import extract_accident


class DashboardRefreshTests(unittest.TestCase):
    def test_calendar_year_is_not_casualties_but_large_real_count_is_kept(self):
        text = "A Colorado man pushing for safety changes where his wife was killed in 2024 died Monday, following a crash."
        self.assertNotIn(2024, [m.value for m in casualty_mentions(text, "fatalities")])
        self.assertIn(
            2024,
            [m.value for m in casualty_mentions("2024 people died in the disaster.", "fatalities")],
        )
        result = extract_accident(
            "Colorado man killed in crash at same intersection where wife died",
            content=text,
            language="en",
        )
        self.assertEqual(result.fatalities, 1)

    def test_one_year_and_timezone_boundaries(self):
        f = pd.DataFrame(
            {
                "first_published_at": [
                    "2025-12-01T16:59:59Z",
                    "2025-12-01T17:00:00Z",
                    "2026-12-01T16:59:59Z",
                    "2026-12-01T17:00:00Z",
                ]
            }
        )
        result, start, end = recent_year_events(f, date(2026, 12, 1))
        self.assertEqual(result.index.tolist(), [1, 2])
        self.assertEqual(start, date(2025, 12, 2))

    def test_country_is_separate_and_same_place_in_two_countries_is_two(self):
        self.assertEqual(
            locality_label({"country": "Australia", "region": "Victoria", "city": "Melbourne"}),
            "Victoria",
        )
        self.assertEqual(locality_label({"city": "Melbourne", "district": "Central"}), "Chưa rõ")
        self.assertEqual(locality_label({"country": "Australia"}), "Chưa rõ")
        f = pd.DataFrame(
            {
                "country": ["Australia", "United States", None],
                "locality_label": ["Victoria", "Victoria", "Chưa rõ"],
            }
        )
        self.assertEqual(event_metrics(f)["countries"], 2)
        self.assertEqual(event_metrics(f)["provinces"], 2)
