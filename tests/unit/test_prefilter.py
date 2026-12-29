import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from news_platform.common.local_orc import read_frame
from news_platform.classification.prefilter import screen_article, screen_frame, classify_screened
from news_platform.classification.run import filter_frame, filter_silver_file


class PrefilterTests(unittest.TestCase):
    def test_road_report_wordings_are_never_rejected(self):
        cases = [
            ("vi", "Ô tô tông xe máy, hai người tử vong"),
            ("vi", "Nam sinh bị cuốn vào gầm container"),
            ("vi", "Xe máy lọt hố trên đường"),
            ("vi", "Tàu hỏa va chạm xe tải tại đường ngang"),
            ("vi", "Cây đổ đè người đi đường"),
            ("vi", "Hai nguoi thiet mang sau va cham"),
            ("en", "Two dead after lorry overturns on M25"),
            ("en", "Child hit by van outside school"),
            ("en", "Pedestrian struck in hit-and-run"),
            ("en", "Six hurt as minibus plunges into ravine"),
            ("en", "Three killed in auto-rickshaw mishap"),
            ("en", "Ute rolls on rural highway"),
            ("en", "Bicyclist knocked down at junction"),
            ("en", "HGV bursts into flames on A1"),
            ("en", "Motorbike rider dies in NH-44 tragedy"),
            ("en", "One injured in multi-vehicle smash"),
        ]
        for language, title in cases:
            with self.subTest(title=title):
                self.assertTrue(screen_article(title, language=language).keep)

    def test_full_description_and_body_are_scanned_without_opening_cutoff(self):
        for field in ("description", "content"):
            for lang, evidence in [
                ("vi", "Xe máy bị hất văng trên đường."),
                ("en", "A pedestrian was struck by a bus."),
            ]:
                kwargs = {field: ("Background information. " * 1800) + evidence}
                self.assertTrue(
                    screen_article("The latest local news bulletin", language=lang, **kwargs).keep
                )

    def test_scope_negation_and_followup_are_not_coarse_exclusions(self):
        for title in [
            "Khởi tố tài xế sau vụ tai nạn",
            "Máy bay rơi trúng xe trên đường",
            "No injuries after truck crash",
            "Bus almost crashes into school",
            "Driver charged after collision",
            "How to avoid road accidents",
        ]:
            self.assertTrue(screen_article(title).keep, title)

    def test_missing_or_unknown_metadata_fails_open(self):
        for title, language in [
            (None, "en"),
            ("Breaking news", "vi"),
            ("An unusual development in the region", "unknown"),
        ]:
            d = screen_article(title, language=language)
            self.assertTrue(d.keep)
            self.assertEqual(d.status, "review")

    def test_article_path_is_evidence_but_domain_is_not(self):
        title = "An unusual development in the region"
        self.assertTrue(screen_article(title, link="https://example.org/tai-nan-moi").keep)
        self.assertFalse(
            screen_article(
                title,
                description="Officials announced education funding.",
                link="https://car-crash.example.org/politics",
            ).keep
        )

    def test_boundary_and_noise_handling(self):
        for title in [
            "The carpet collection is available today",
            "The business strategy was discussed yesterday",
        ]:
            self.assertFalse(
                screen_article(
                    title,
                    description="The programme provides additional classroom resources, new teaching materials and education funding for local schools.",
                    language="en",
                ).keep
            )
        self.assertFalse(
            screen_article(
                "New education programme announced for schools",
                description="<nav>Truck crash</nav>The programme provides additional classroom resources, new teaching materials and education funding for local schools.",
                language="en",
            ).keep
        )

    def test_uncertain_is_not_a_confirmed_event(self):
        for lang, title in [("en", "Bus rolls on highway"), ("vi", "Bi kịch sau va chạm")]:
            self.assertEqual(classify_screened(title, language=lang).label, "uncertain")
        self.assertEqual(
            classify_screened("Khởi tố tài xế gây tai nạn chết người").label, "not_accident"
        )

    def test_title_only_without_evidence_waits_for_body(self):
        d = screen_article("An evening that changed everything", language="en")
        self.assertTrue(d.keep)
        self.assertEqual(d.reason, "title_only_needs_body")
        self.assertEqual(classify_screened("Một buổi chiều không thể nào quên").label, "uncertain")

    def test_invalid_metadata_is_retained_for_validation(self):
        self.assertTrue(screen_article({"bad": "value"}, language="en").keep)
        self.assertEqual(classify_screened({"bad": "value"}).label, "uncertain")

    def test_generic_english_bulletins_and_hazards_wait_for_body(self):
        cases = [
            (
                "Police blotter for Nov. 25",
                "This report contains public information available from local emergency response and law enforcement organizations.",
            ),
            (
                "Flash flooding wreaks havoc on theme parks after downpour",
                "The water rose rapidly and people needed help getting to safety.",
            ),
            (
                "Fire sends thick black smoke over Enterprise Way",
                "Witnesses reported thick smoke near two dealerships.",
            ),
            (
                "Heavy rain and huge wind gusts slam Americans during Thanksgiving",
                "Severe weather has caused widespread power outages.",
            ),
            (
                "State Police Calls: Theft, Harassment and Suspected DUI Investigated",
                "Troopers released details of incidents recorded during the previous week across several townships.",
            ),
        ]
        for title, lead in cases:
            d = screen_article(title, lead, language="en")
            self.assertTrue(d.keep)
            self.assertEqual(d.status, "review")
            self.assertEqual(classify_screened(title, lead, language="en").label, "uncertain")

    def test_regional_vehicles_and_unicode_hyphens_are_not_lost(self):
        for title in [
            "Biker skids into ditch",
            "Two-wheeler skids into ditch",
            "Matatu veers into field",
            "Boda-boda skids at bend",
            "Person struck in hit\u2011and\u2011run",
        ]:
            self.assertTrue(
                screen_article(title, "Local authorities are at the scene.", language="en").keep,
                title,
            )

    def test_frame_preserves_fields_and_does_not_mutate(self):
        frame = pl.DataFrame(
            {
                "article_key": ["existing"],
                "title": ["Truck crash"],
                "language": ["en"],
                "content": ["Original evidence"],
            }
        )
        result = screen_frame(frame)
        self.assertNotIn("prefilter_keep", frame.columns)
        self.assertEqual(result["article_key"][0], "existing")
        self.assertEqual(result["content"][0], "Original evidence")
        self.assertTrue(result["prefilter_keep"][0])
        self.assertEqual(screen_frame(frame.head(0)).height, 0)

    def test_english_never_enters_vietnamese_semantic_classifier(self):
        with patch(
            "news_platform.classification.accident.classify_accident",
            side_effect=AssertionError("Wrong language"),
        ):
            row = filter_frame(pl.DataFrame({"title": ["Truck crash"], "language": ["en"]})).row(
                0, named=True
            )
        self.assertEqual(row["accident_label"], "accident")
        self.assertNotIn("prefilter_keep", row)

    def test_no_english_rss_signal_is_not_a_final_scope_rejection(self):
        title = "New education programme launched across local schools"
        lead = "Authorities published detailed curriculum changes, teacher training plans and classroom resources for the next academic year."
        screen = screen_article(title, lead, language="en")
        self.assertFalse(screen.keep)
        self.assertEqual(screen.status, "no_signal")
        with patch(
            "news_platform.classification.accident.classify_accident",
            side_effect=AssertionError("Vietnamese classifier"),
        ):
            decision = classify_screened(title, lead, language="en")
        self.assertEqual(decision.label, "uncertain")
        self.assertEqual(decision.reason, "rss_no_signal_scope_unverified")

    def test_direct_classifier_keeps_all_rows_in_classified_archive(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "input.parquet"
            pl.DataFrame(
                {
                    "article_key": ["low-priority"],
                    "language": ["en"],
                    "title": ["New education programme launched across local schools"],
                    "description": [
                        "Authorities published detailed curriculum changes, teacher training plans and classroom resources for the next academic year."
                    ],
                }
            ).write_parquet(path)
            before = path.read_bytes()
            with patch(
                "news_platform.classification.run.enrich_candidate_bodies",
                side_effect=lambda df, _: df,
            ):
                counts = filter_silver_file(path, root / "output")
            self.assertEqual(counts["not_accident"], 1)
            self.assertEqual(counts["uncertain"], 0)
            row = read_frame(root / "output/classified.orc").row(0, named=True)
            self.assertNotIn("prefilter_keep", row)
            self.assertFalse((root / "output/prefilter_candidates.orc").exists())
            self.assertEqual(row["article_key"], "low-priority")
            self.assertEqual(path.read_bytes(), before)

    def test_rss_categories_are_weak_evidence_not_confirmed_incidents(self):
        d = screen_article(
            "An update about local events",
            "The authorities released new information.",
            language="en",
            categories=[{"term": "Road accidents"}],
        )
        self.assertTrue(d.keep)
        self.assertEqual(d.status, "review")
        self.assertIn("categories/", d.evidence)
        f = screen_frame(
            pl.DataFrame(
                {
                    "title": ["An update about local events"],
                    "description": ["The authorities released new information."],
                    "language": ["en"],
                    "categories": [["Road accidents"]],
                }
            )
        )
        self.assertTrue(f["prefilter_keep"][0])

    def test_short_and_boilerplate_rss_cannot_justify_rejection(self):
        for lead in [
            "More information will follow.",
            "This report contains public information available from local emergency response and law enforcement organizations.",
            "<p>The post Latest updates from local authorities at the public information desk appeared first on Local News.</p>",
        ]:
            d = screen_article("Wednesday updates from local authorities", lead, language="en")
            self.assertTrue(d.keep)
            self.assertEqual(d.reason, "rss_information_insufficient")
        d = screen_article(
            "Wednesday updates from local authorities",
            "More information will follow.",
            content="More information will follow.",
            language="en",
        )
        self.assertTrue(d.keep)

    def test_direct_scope_partitions_replace_priority_archive(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "input.parquet"
            frame = pl.DataFrame(
                {
                    "title": [
                        "Khởi tố tài xế gây tai nạn chết người",
                        "Bus crash injures three passengers",
                    ],
                    "language": ["vi", "en"],
                    "article_key": ["followup", "english"],
                }
            )
            frame.write_parquet(path)
            before = path.read_bytes()
            with patch(
                "news_platform.classification.run.enrich_candidate_bodies",
                side_effect=lambda df, _: df,
            ):
                counts = filter_silver_file(path, root / "output")
            self.assertEqual(counts["accident"], 1)
            self.assertEqual(counts["uncertain"], 0)
            self.assertEqual(counts["not_accident"], 1)
            candidates = read_frame(root / "output/classified.orc")
            self.assertEqual(candidates.height, 2)
            self.assertEqual(path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
