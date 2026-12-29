import unittest

import polars as pl

from news_platform.config import AccidentExtraction
from news_platform.extraction.accident import extract_accident, extract_frame
from news_platform.extraction.publisher_country import apply_publisher_country, publisher_info
from news_platform.matching.adapter import prepare_article
from news_platform.matching.aggregation import aggregate_members


class PublisherCountryTests(unittest.TestCase):
    def test_unknown_scene_uses_registered_publisher_and_records_assumption(self):
        r = extract_accident("Car crash on Main Street", language="en", source="cbsnews.com")
        self.assertEqual(
            (r.country, r.publisher_country, r.country_method),
            ("United States", "United States", "publisher_default"),
        )
        self.assertIn("country_assumed_from_publisher", r.review_reasons)
        self.assertIn("assumed", r.evidence["country"][0])
        self.assertIsNone(r.city)
        self.assertIsNone(r.region)

    def test_foreign_article_geography_wins_over_publisher(self):
        r = extract_accident("Car crashes in Nanaimo", language="en", source="cbsnews.com")
        self.assertEqual(
            (r.country, r.publisher_country, r.country_method),
            ("Canada", "United States", "gazetteer_context"),
        )
        self.assertNotIn("country_assumed_from_publisher", r.review_reasons)

    def test_default_only_selects_a_country_consistent_with_candidates(self):
        r = extract_accident("Car crashes in London", language="en", source="cbsnews.com")
        self.assertEqual((r.country, r.country_method), ("United States", "publisher_default"))
        self.assertEqual(r.city, "London")
        r = AccidentExtraction(evidence={"country_candidate_codes": ["CA", "GB"]})
        apply_publisher_country(r, "cbsnews.com")
        self.assertIsNone(r.country)
        self.assertIn("publisher_country_conflicts_with_text", r.review_reasons)

    def test_unknown_or_spoofed_source_has_no_default(self):
        for source in ("example.com", "cbsnews.com.evil.example", "https://cbsnews.com"):
            self.assertIsNone(publisher_info(source))
            self.assertIsNone(
                extract_accident("Car crash on Main Street", language="en", source=source).country
            )

    def test_tv_suffix_is_not_assumed_to_be_tuvalu(self):
        r = extract_accident("Car crash on Main Street", language="en", source="news.stv.tv")
        self.assertEqual((r.country, r.country_method), ("United Kingdom", "publisher_default"))

    def test_multi_incident_or_conflicting_geography_stays_in_review(self):
        self.assertIsNone(
            extract_accident(
                "Two injured in separate crashes", language="en", source="cbsnews.com"
            ).country
        )
        multi = extract_accident(
            "Two injured in separate crashes in Nanaimo", language="en", source="cbsnews.com"
        )
        self.assertIsNone(multi.country_method)
        r = extract_accident("Car crashes in Nanaimo, Ontario", language="en", source="cbsnews.com")
        self.assertIsNone(r.country)

    def test_frame_and_uncertain_scope(self):
        rows = [
            dict(
                title="Car crash on Main Street",
                source="cbsnews.com",
                language="en",
                accident_label=label,
            )
            for label in ("accident", "uncertain", "not_accident")
        ]
        f = extract_frame(pl.DataFrame(rows))
        self.assertEqual(f["country"].to_list(), ["United States", None, None])
        self.assertEqual(f["country_method"].to_list(), ["publisher_default", None, None])

    def test_foreign_country_complement_is_not_replaced_by_source(self):
        r = extract_accident(
            "Truck crash on a road",
            "The accidents took place in the Dhofar governorate of Oman.",
            language="en",
            source="khaleejtimes.com",
        )
        self.assertEqual((r.country, r.country_method), ("Oman", "gazetteer_context"))

    def test_nearby_foreign_place_pair_is_not_forced_into_source_country(self):
        r = extract_accident(
            "Singer dies in motorcycle crash",
            content="The singer died in a motorcycle crash in Lucan, near Dublin.",
            language="en",
            source="complex.com",
        )
        self.assertNotEqual(r.country, "United States")
        self.assertIn("publisher_country_needs_geo_review", r.review_reasons)

    def test_numeric_multiple_accidents_do_not_default_to_one_country(self):
        r = extract_accident(
            "Fuel tanker crash: 2 accidents on 1 Oman road",
            language="en",
            source="khaleejtimes.com",
        )
        self.assertIsNone(r.country)
        self.assertIn("multiple_events_in_article", r.review_reasons)

    def test_actual_country_is_preferred_over_a_newer_default_in_event(self):
        def article(key, country, method, day):
            return prepare_article(
                dict(
                    article_key=key,
                    source="cbsnews.com",
                    link=f"https://cbsnews.com/{key}",
                    title="Car crash in city of Springfield",
                    province=None,
                    language="en",
                    country=country,
                    country_method=method,
                    publisher_country="United States",
                    city="Springfield",
                    pub_date=f"2026-11-{day:02d}T12:00:00Z",
                    vehicles=[],
                    review_reasons=[],
                )
            )

        known = article("a", "Canada", "text_context", 1)
        assumed = article("b", "United States", "publisher_default", 2)
        r = aggregate_members([known, assumed])
        self.assertEqual(r["country"], "Canada")
        self.assertNotIn("country_assumed_from_publisher", r["reasons"])
        r = aggregate_members([assumed])
        self.assertEqual(r["country"], "United States")
        self.assertIn("country_assumed_from_publisher", r["reasons"])

    def test_provenance_survives_gold_snapshot_and_public_fields(self):
        from news_platform.matching.kernel import propose_gold
        from news_platform.matching.snapshot import SnapshotRepository

        f = extract_frame(
            pl.DataFrame(
                [
                    dict(
                        article_key="a",
                        source="cbsnews.com",
                        language="en",
                        accident_label="accident",
                        link="https://cbsnews.com/a",
                        pub_date="2026-11-20T12:00:00Z",
                        title="Car crashes in the city of Springfield",
                    )
                ]
            )
        )
        changes, _ = propose_gold(
            {},
            f.with_columns(pl.lit(False).alias("is_duplicate")),
            72,
            settings={"semantic_model": None},
        )
        repo = SnapshotRepository(changes)
        self.assertEqual(repo.read_articles()["a"]["country_method"], "publisher_default")
        self.assertEqual(changes["articles"][0]["country_method"], "publisher_default")


if __name__ == "__main__":
    unittest.main()
