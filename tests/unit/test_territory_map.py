import unittest
import pandas as pd
from news_platform.dashboard.territory_map import (
    boundaries,
    territory_counts,
    region_code,
    colored_features,
    fill_color,
)


class TerritoryTests(unittest.TestCase):
    def test_vietnam_34_and_merged_names(self):
        self.assertEqual(len(boundaries("VNM")["features"]), 34)
        code = region_code({"province": "Lâm Đồng"}, "VNM")
        self.assertEqual(code, region_code({"province": "Bình Thuận"}, "VNM"))
        self.assertEqual(code, region_code({"province": "Đắk Nông"}, "VNM"))
        self.assertIsNone(region_code({"province": "Không rõ"}, "VNM"))

    def test_country_unique_events_and_missing(self):
        frame = pd.DataFrame(
            {
                "event_id": ["a", "a", "b", "c"],
                "country": ["Vietnam", "Vietnam", "United States", None],
            }
        )
        counts, missing, total = territory_counts.__wrapped__(frame)
        self.assertEqual(counts, {"VNM": 1, "USA": 1})
        self.assertEqual((missing, total), (1, 3))
        features, mapped = colored_features(counts)
        self.assertEqual(mapped, 2)
        self.assertTrue(any(f["properties"]["events"] is None for f in features["features"]))

    def test_state_ambiguity_and_country_scope(self):
        self.assertEqual(region_code({"region": "California"}, "USA"), "US-CA")
        self.assertIsNone(region_code({"region": "California"}, "VNM"))
        frame = pd.DataFrame(
            {
                "event_id": ["a", "b", "c"],
                "country": ["United States", "United States", "Vietnam"],
                "region": ["California", None, "Hà Nội"],
            }
        )
        counts, missing, total = territory_counts.__wrapped__(frame, "USA")
        self.assertEqual(counts, {"US-CA": 1})
        self.assertEqual((missing, total), (1, 2))

    def test_color_is_absolute(self):
        self.assertNotEqual(fill_color(None), fill_color(1))
        self.assertNotEqual(fill_color(1), fill_color(50))
        self.assertEqual(fill_color(200), fill_color(2000))
