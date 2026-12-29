"""Counterexamples discovered by inspecting real RSS pairs and event evidence."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl
from news_platform.common.local_orc import read_frame
from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article
from news_platform.matching.identity_evidence import clock_minutes
from news_platform.matching.matching import decide_match
from news_platform.matching.profile import compare_profiles, incident_profile, road_token
from news_platform.matching.repository import EventRepository
from news_platform.preprocessing.content_dedup import detect_duplicate_articles


def article(key, **changes):
    r = dict(
        article_key=key,
        source="test",
        link="https://example.com/" + key,
        title="Crash on Main Street",
        description="Police confirmed two people injured after a collision on Main Street.",
        pub_date="2026-11-29T10:00:00Z",
        language="en",
        province=None,
        country="United States",
        region="Illinois",
        city="Springfield",
        road="Main Street",
        incident_date="2026-11-28",
        vehicles=["ô tô"],
        review_reasons=[],
    )
    r.update(changes)
    return r


def duplicate(a, b):
    return detect_duplicate_articles(pl.DataFrame([a, b]))["is_duplicate"][1]


class DeepIdentityTests(unittest.TestCase):
    def test_man_and_woman_are_not_duplicates(self):
        self.assertFalse(
            duplicate(
                article("a", title="Man reported missing in Philadelphia"),
                article("b", title="Woman reported missing in Philadelphia"),
            )
        )

    def test_empty_lead_cannot_prove_repeated_headline_is_copy(self):
        self.assertFalse(
            duplicate(
                article("a", title="Man reported missing in Philadelphia", description=""),
                article("b", title="Man reported missing in Philadelphia", description=""),
            )
        )

    def test_transcript_is_not_original_article(self):
        self.assertFalse(
            duplicate(
                article("a", title="Interview with rescue team after the crash"),
                article("b", title="Transcript: Interview with rescue team after the crash"),
            )
        )

    def test_supplemental_notice_not_original_notice(self):
        self.assertFalse(
            duplicate(
                article("a", title="State roadworks notice to contractors"),
                article("b", title="Supplemental state roadworks notice to contractors"),
            )
        )

    def test_quoted_subjects_differ_despite_shared_introduction(self):
        self.assertFalse(
            duplicate(
                article("a", title='Saturday Sessions: Band performs "Sweet Forever"'),
                article("b", title='Saturday Sessions: Band performs "White Roses"'),
            )
        )

    def test_new_information_after_shared_lead_is_preserved(self):
        initial = article("a")
        update = article(
            "b",
            description=initial["description"]
            + " Investigators identified the overturned truck and found damaged traffic signals nearby.",
        )
        self.assertFalse(duplicate(initial, update))

    def test_small_narrative_change_is_candidate_and_keeps_processing(self):
        a = article(
            "a",
            description="Police confirmed two people injured after a collision on Main Street in Springfield.",
        )
        b = article(
            "b",
            description="Police confirmed two people injured after a collision on Main Street in Springfield downtown.",
        )
        r = detect_duplicate_articles(pl.DataFrame([a, b]))
        self.assertFalse(r["is_duplicate"][1])
        self.assertEqual(r["duplicate_status"][1], "candidate")
        self.assertEqual(r["duplicate_candidate_of_article_key"][1], "a")

    def test_added_body_fact_without_number_is_not_discarded(self):
        body = "Police confirmed two people injured after a collision on Main Street. " * 12
        r = detect_duplicate_articles(
            pl.DataFrame(
                [
                    article("a", content=body),
                    article("b", content=body + "The driver fled the scene."),
                ]
            )
        )
        self.assertFalse(r["is_duplicate"][1])
        self.assertEqual(r["duplicate_status"][1], "candidate")

    def test_candidate_reaches_a2_filter_and_extraction(self):
        from news_platform.common.processing import prepare

        source = "tuoitre"
        a = article(
            "a",
            source=source,
            input_fingerprint="a",
            language="vi",
            country="Vietnam",
            province="Hà Nội",
            region="Hà Nội",
            city=None,
            road="đường Xuân Thủy",
            title="Xe tải va chạm xe máy làm 2 người bị thương tại Hà Nội",
            description="Xe tải va chạm xe máy trên đường Xuân Thủy (Hà Nội) khiến 2 người bị thương.",
        )
        b = {
            **a,
            "article_key": "b",
            "link": "https://example.com/b",
            "input_fingerprint": "b",
            "description": a["description"] + " phía đông.",
        }
        with TemporaryDirectory() as temp:
            catalog, paths = prepare(pl.DataFrame([a, b]), Path(temp), enrich=False)
            self.assertEqual(catalog["accident_label"].to_list(), ["accident", "accident"])
            self.assertEqual(catalog["duplicate_status"].to_list(), ["unique", "candidate"])
            self.assertEqual(read_frame(paths[source]).height, 2)

    def test_same_set_of_numbers_with_swapped_outcomes_is_update(self):
        common = "The highway was closed while police investigated the collision."
        a = article("a", description="Two people killed and three people injured. " + common)
        b = article("b", description="Three people killed and two people injured. " + common)
        self.assertFalse(duplicate(a, b))

    def test_vietnamese_swapped_outcomes_is_update(self):
        common = dict(
            language="vi", title="Tai nạn trên quốc lộ", country="Vietnam", region=None, city=None
        )
        a = article(
            "a",
            **common,
            description="Hai người tử vong, ba người bị thương. Cảnh sát đang điều tra vụ tai nạn.",
        )
        b = article(
            "b",
            **common,
            description="Ba người tử vong, hai người bị thương. Cảnh sát đang điều tra vụ tai nạn.",
        )
        self.assertFalse(duplicate(a, b))

    def test_copied_long_rss_remains_duplicate(self):
        self.assertTrue(duplicate(article("a"), article("b")))

    def test_identical_saved_body_is_enough_with_short_lead(self):
        body = "Two people were injured in a collision on Main Street during the morning."
        self.assertTrue(
            duplicate(
                article("a", description="Police are investigating.", content=body),
                article("b", description="Police are investigating.", content=body),
            )
        )

    def test_full_registration_and_named_scene_without_country(self):
        common = dict(
            country=None,
            region=None,
            city=None,
            road=None,
            vehicles=[],
            title="Four killed in road accident",
            description="Four people killed in a road accident at Baramulla district. The vehicle bearing registration number JK01P-2583 was involved.",
            review_reasons=["missing_incident_details"],
            incident_date=None,
        )
        a, b = prepare_article(article("a", **common)), prepare_article(article("b", **common))
        self.assertFalse(a["reasons"])
        self.assertFalse(b["reasons"])
        self.assertEqual(compare_profiles(a, b)["identity"], 1.0)
        self.assertIsNone(a["country"])
        self.assertIsNone(a["province"])

    def test_registration_alone_without_named_scene_does_not_resolve_country(self):
        a = prepare_article(
            article(
                "a",
                country=None,
                region=None,
                city=None,
                road=None,
                title="Crash",
                description="The vehicle bearing registration number JK01P-2583 crashed.",
            )
        )
        self.assertIn("country_missing", a["reasons"])

    def test_same_ward_and_generic_vehicle_not_event_identity(self):
        class TopicOnly:
            def similarity(self, a, b):
                return 0.4

            def semantic_similarity(self, a, b):
                return 0.99

        a = prepare_article(
            article(
                "a",
                title="Vehicle collision",
                road=None,
                ward="Central",
                description="Police are investigating.",
            )
        )
        b = prepare_article(
            article(
                "b",
                title="Vehicle collision",
                road=None,
                ward="Central",
                description="An investigation is underway.",
            )
        )
        e = {"event_id": "E", "text": a["text"], "members": [a]}
        result = decide_match(b, [e], TopicOnly(), MatchConfig(semantic_model=None))
        self.assertNotEqual(result["decision"], "matched")
        self.assertIsNone(result["scores"][0]["evidence"]["identity"])

    def test_same_road_day_but_explicit_clocks_veto(self):
        a = prepare_article(article("a", incident_time_text="6:00 a.m."))
        b = prepare_article(article("b", incident_time_text="8:00 p.m."))
        self.assertIn("conflicting_incident_clock", compare_profiles(a, b)["conflicts"])

    def test_matching_marker_ward_date_with_conflicting_road_goes_to_review(self):
        class TextScores:
            def similarity(self, a, b):
                return 0.7

            def semantic_similarity(self, a, b):
                return 0.95

        a = prepare_article(article("a", ward="Central", content="Crash at Km10+600."))
        b = prepare_article(
            article("b", ward="Central", road="Other Road", content="Crash at Km10+600.")
        )
        result = decide_match(
            b, [{"event_id": "E", "text": a["text"], "members": [a]}], TextScores(), MatchConfig()
        )
        self.assertEqual(result["decision"], "needs_review")
        self.assertIn("scene_agrees_but_road_label_conflicts", result["reasons"])

    def test_uncertain_scope_does_not_create_event(self):
        a = prepare_article(article("a", accident_label="uncertain"))
        result = decide_match(a, [], None, MatchConfig())
        self.assertEqual(result["decision"], "needs_review")
        self.assertIn("upstream_scope_uncertain", result["reasons"])

    def test_generic_pedestrian_and_rail_crossing_are_not_identity(self):
        common = dict(
            language="vi",
            country="Vietnam",
            province="Hà Nội",
            region="Hà Nội",
            road=None,
            city=None,
            description="Sáng 28/11, cảnh sát đang điều tra.",
            vehicles=["ô tô"],
        )
        a = prepare_article(
            article("a", **common, title="Người đi bộ bị ô tô tông tại đường ngang đường sắt")
        )
        b = prepare_article(
            article("b", **common, title="Ô tô va chạm người đi bộ khi qua đường ngang đường sắt")
        )
        self.assertIsNone(compare_profiles(a, b)["identity"])

    def test_small_clock_difference_not_veto(self):
        a = prepare_article(article("a", incident_time_text="6:00 a.m."))
        b = prepare_article(article("b", incident_time_text="6:30 a.m."))
        self.assertNotIn("conflicting_incident_clock", compare_profiles(a, b)["conflicts"])

    def test_clock_parser_does_not_guess_english_am_pm(self):
        self.assertIsNone(clock_minutes("around 5:30"))
        self.assertEqual(clock_minutes("5 p.m."), 17 * 60)
        self.assertEqual(clock_minutes("khoảng 20h26"), 20 * 60 + 26)
        self.assertEqual(clock_minutes("13 giờ 20 phút"), 13 * 60 + 20)
        self.assertIsNone(clock_minutes("25:99 p.m."))

    def test_different_kilometre_segments_veto(self):
        a = prepare_article(article("a", description="Collision at Km 10+250 on the highway."))
        b = prepare_article(article("b", description="Collision at Km 50+250 on the highway."))
        self.assertIn("conflicting_road_segment", compare_profiles(a, b)["conflicts"])

    def test_rounded_milepost_does_not_veto(self):
        a = prepare_article(article("a", description="Collision at mile marker 22.4."))
        b = prepare_article(article("b", description="Collision at mile marker 22."))
        self.assertNotIn("conflicting_road_segment", compare_profiles(a, b)["conflicts"])

    def test_masked_license_plate_is_not_unique_identity(self):
        a = prepare_article(article("a", content="Vehicle 29B-404.XX was involved."))
        self.assertFalse(incident_profile(a)["identifiers"])
        b = prepare_article(article("b", content="Vehicle 29B-404.35 was involved."))
        self.assertIn("29b-404.35", incident_profile(b)["identifiers"])

    def test_extractor_unknown_date_not_recreated_from_reporting_date(self):
        a = prepare_article(
            article(
                "a",
                language="vi",
                description="Ngày 28/11, công an cho biết về vụ tai nạn.",
                incident_date=None,
                review_reasons=["missing_incident_date"],
            )
        )
        self.assertFalse(incident_profile(a)["incident_dates"])

    def test_vietnamese_lowercase_diacritics_do_not_extend_place(self):
        a = prepare_article(
            article(
                "a",
                language="vi",
                road=None,
                title="Tai nạn trên đường Xuân Thủy ở khu vực đông dân",
                description="",
            )
        )
        self.assertEqual(incident_profile(a)["places"]["road"], ["xuân thủy"])

    def test_spaced_hyphenated_route_and_abbreviation_normalization(self):
        self.assertEqual(
            road_token("cao tốc Phan Thiết – Dầu Giây"), road_token("Phan Thiết-Dầu Giây")
        )
        self.assertEqual(road_token("US22"), road_token("US-22"))

    def test_foreign_missing_country_reason_is_specific(self):
        a = prepare_article(article("a", country=None))
        self.assertIn("country_missing", a["reasons"])
        self.assertNotIn("province_missing", a["reasons"])

    def test_country_alias_and_city_retrieval_with_missing_region(self):
        with TemporaryDirectory() as temp:
            repo = EventRepository(Path(temp) / "events.duckdb")
            repo.initialize()
            try:
                a = prepare_article(article("a"))
                repo.insert_article(a)
                repo.save_assignment(a, {"decision": "new_event"}, "config", "model")
                stored = repo.read_articles()
                b = prepare_article(article("b", region=None, country="USA"))
                candidates = repo.find_candidates(b, MatchConfig(semantic_model=None), stored)
                self.assertEqual(len(candidates), 1)
                self.assertNotIn("conflicting_country", compare_profiles(a, b)["conflicts"])
            finally:
                repo.close()


if __name__ == "__main__":
    unittest.main()
