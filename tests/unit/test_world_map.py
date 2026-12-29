import unittest
from unittest.mock import patch
import pandas as pd
from news_platform.dashboard.world_map import city_counts, locate_city


class WorldMapTests(unittest.TestCase):
    def test_country_and_state_disambiguate_cities(self):
        one = dict(
            geonameid=1,
            name="Springfield",
            countrycode="US",
            admin1code="IL",
            latitude=39.8,
            longitude=-89.6,
        )
        two = dict(one, geonameid=2, admin1code="MA", latitude=42.1, longitude=-72.6)
        index = (
            {"united states": "US"},
            {"1": one, "2": two},
            {("US", "springfield"): {"1", "2"}},
            {("US", "illinois"): {"IL"}},
        )
        with patch("news_platform.dashboard.world_map.city_index", return_value=index):
            self.assertIsNone(locate_city("United States", "Springfield"))
            self.assertEqual(
                locate_city("United States", "Springfield", "Illinois")["geonameid"], 1
            )
            self.assertIsNone(locate_city("Australia", "Springfield", "Illinois"))
            self.assertIsNone(locate_city("United States", None, "Illinois"))

    def test_count_unique_events_not_articles_and_report_unmapped(self):
        events = pd.DataFrame(
            {
                "event_id": ["a", "a", "b", "c"],
                "country": ["US"] * 4,
                "city": ["X", "X", "X", None],
                "article_count": [10, 10, 1, 20],
            }
        )
        city = dict(geonameid=1, name="X", latitude=10, longitude=20)
        with patch(
            "news_platform.dashboard.world_map.locate_city",
            side_effect=lambda country, name, *args: city if name == "X" else None,
        ):
            result, missing = city_counts.__wrapped__(events)
        self.assertEqual(result.events.tolist(), [2])
        self.assertEqual(missing, 1)

    def test_vietnamese_province_is_not_a_city_capital(self):
        self.assertIsNone(locate_city("Vietnam", None, province="Lâm Đồng"))
        hanoi = locate_city("Vietnam", None, province="Hà Nội")
        self.assertEqual(hanoi["geonameid"], 1581130)
        self.assertIsNone(locate_city("Vietnam", "Hanoi"))
