from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl
from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article
from news_platform.matching.matching import decide_match
from news_platform.matching.profile import compare_profiles
from news_platform.matching.repository import EventRepository, DDL
from news_platform.matching.similarity import TextModel
from news_platform.preprocessing.content_dedup import detect_duplicate_articles


def row(key, **changes):
    result = dict(
        article_key=key,
        source="test",
        link="https://example.com/" + key,
        title="Two people injured in car crash on Main Street",
        description="The crash occurred on November 28 in Springfield.",
        pub_date="2026-11-29T10:00:00Z",
        language="en",
        province=None,
        country="United States",
        region="Illinois",
        city="Springfield",
        road="Main Street",
        incident_date="2026-11-28",
        vehicles=["ô tô"],
        fatalities=None,
        injuries=2,
        review_reasons=[],
    )
    result.update(changes)
    return result


def decision(a, b):
    a, b = prepare_article(a), prepare_article(b)
    model = TextModel([a["text"], b["text"]], semantic_model=None)
    candidate = {"event_id": "E", "text": a["text"], "members": [a]}
    return decide_match(b, [candidate], model, MatchConfig(semantic_model=None))


class BilingualIdentityTests(unittest.TestCase):
    def test_copied_rss_is_marked_without_removing_rows(self):
        r = detect_duplicate_articles(pl.DataFrame([row("a"), row("b")]))
        self.assertEqual(r.height, 2)
        self.assertEqual(r["is_duplicate"].to_list(), [False, True])

    def test_changed_numeric_count_is_retained(self):
        r = detect_duplicate_articles(
            pl.DataFrame(
                [row("a", description="2 people injured"), row("b", description="3 people injured")]
            )
        )
        self.assertFalse(any(r["is_duplicate"]))

    def test_changed_word_count_is_retained(self):
        r = detect_duplicate_articles(
            pl.DataFrame(
                [row("a"), row("b", title="Three people injured in car crash on Main Street")]
            )
        )
        self.assertFalse(any(r["is_duplicate"]))

    def test_equivalent_written_number_does_not_block_copy(self):
        r = detect_duplicate_articles(
            pl.DataFrame(
                [
                    row("a", description="Two people injured in the crash on Main Street."),
                    row("b", description="2 people injured in the crash on Main Street."),
                ]
            )
        )
        self.assertTrue(r["is_duplicate"][1])

    def test_syndication_channel_number_is_not_a_casualty_update(self):
        a = row(
            "a",
            description="Two people were injured in the crash. The post Crash appeared first on Channel 13.",
        )
        b = row(
            "b",
            description="Two people were injured in the crash. The post Crash appeared first on Channel 4.",
        )
        r = detect_duplicate_articles(pl.DataFrame([a, b]))
        self.assertTrue(r["is_duplicate"][1])

    def test_changed_negation_is_not_suppressed(self):
        r = detect_duplicate_articles(
            pl.DataFrame(
                [
                    row("a"),
                    row("b", description="The crash did not occur on November 28 in Springfield."),
                ]
            )
        )
        self.assertFalse(any(r["is_duplicate"]))

    def test_different_scene_is_not_suppressed_by_similar_rss(self):
        r = detect_duplicate_articles(
            pl.DataFrame(
                [
                    row("a"),
                    row("b", title="Two people injured in car crash on Oak Avenue", road=None),
                ]
            )
        )
        self.assertFalse(any(r["is_duplicate"]))

    def test_final_survivor_count_survives_aggregation(self):
        from news_platform.matching.aggregation import aggregate_members

        a = prepare_article(row("a", injuries=1, review_reasons=["injury_status_updated"]))
        self.assertEqual(aggregate_members([a])["injuries"], 1)

    def test_latest_approximate_update_clears_stale_exact_total(self):
        from news_platform.matching.aggregation import aggregate_members

        a = prepare_article(row("a", injuries=2, pub_date="2026-11-28T12:00:00Z"))
        b = prepare_article(row("b", injuries=None, review_reasons=["approximate_injuries"]))
        self.assertIsNone(aggregate_members([a, b])["injuries"])

    def test_changed_body_is_not_lost_behind_identical_rss(self):
        a = row("a", content="Two people injured. " + "The crash is under investigation. " * 10)
        b = row("b", content="Three people injured. " + "The crash is under investigation. " * 10)
        r = detect_duplicate_articles(pl.DataFrame([a, b]))
        self.assertFalse(any(r["is_duplicate"]))

    def test_unseen_body_not_assumed_equal(self):
        r = detect_duplicate_articles(
            pl.DataFrame([row("a", content="Details of the accident."), row("b", content=None)])
        )
        self.assertFalse(any(r["is_duplicate"]))

    def test_language_boundary_and_missing_date_preserve_articles(self):
        r = detect_duplicate_articles(
            pl.DataFrame([row("a"), row("b", language="vi"), row("c", pub_date=None)])
        )
        self.assertFalse(any(r["is_duplicate"]))

    def test_shared_boilerplate_does_not_suppress_other_headline(self):
        body = "Contact our accident lawyers for information and assistance. " * 50
        r = detect_duplicate_articles(
            pl.DataFrame(
                [
                    row("a", content=body),
                    row(
                        "b",
                        title="Bus overturns outside hospital during evening rush",
                        description="Police are investigating the rollover.",
                        content=body,
                    ),
                ]
            )
        )
        self.assertFalse(any(r["is_duplicate"]))

    def test_foreign_region_is_not_a_vietnamese_province(self):
        a = prepare_article(row("a"))
        self.assertIsNone(a["province"])
        self.assertFalse(a["reasons"])

    def test_country_alone_requires_review(self):
        a = prepare_article(row("a", region=None, city=None))
        self.assertIn("region_or_city_missing", a["reasons"])

    def test_same_foreign_incident_matches(self):
        self.assertEqual(decision(row("a"), row("b", injuries=3))["decision"], "matched")

    def test_foreign_country_road_and_date_are_vetoes(self):
        for changes, reason in [
            ({"country": "Canada"}, "conflicting_country"),
            ({"road": "Oak Avenue"}, "conflicting_road"),
            ({"incident_date": "2026-11-27"}, "conflicting_incident_date"),
        ]:
            result = decision(row("a"), row("b", **changes))
            self.assertEqual(result["decision"], "new_event")
            self.assertIn(reason, result["scores"][0]["conflicts"])

    def test_foreign_publication_day_is_not_incident_day(self):
        a, b = (
            prepare_article(row("a", incident_date=None)),
            prepare_article(row("b", incident_date=None)),
        )
        self.assertFalse(compare_profiles(a, b)["same_publication_day"])
        self.assertNotEqual(
            decision(row("a", incident_date=None), row("b", incident_date=None))["decision"],
            "matched",
        )

    def test_cached_profile_does_not_leak_structured_dates(self):
        a, b = prepare_article(row("a")), prepare_article(row("b", incident_date="2026-11-27"))
        self.assertIn("conflicting_incident_date", compare_profiles(a, b)["conflicts"])
        self.assertNotIn("conflicting_incident_date", compare_profiles(a, a)["conflicts"])

    def test_structured_and_text_road_have_same_identity(self):
        common = dict(
            language="vi",
            country="Vietnam",
            province="Hà Nội",
            region="Hà Nội",
            city=None,
            title="Xe tải va chạm xe máy trên đường Xuân Thủy",
            description="Tai nạn xảy ra ngày 28/11.",
            incident_date="2026-11-28",
            vehicles=["xe tải", "xe máy"],
        )
        a = prepare_article(row("a", **common, road="đường Xuân Thủy"))
        b = prepare_article(row("b", **common, road=None))
        evidence = compare_profiles(a, b)
        self.assertNotIn("conflicting_road", evidence["conflicts"])
        self.assertIn("road:xuân thủy", evidence["shared_places"])

    def test_repository_roundtrip_and_foreign_candidate_blocking(self):
        with TemporaryDirectory() as tmp:
            repo = EventRepository(Path(tmp) / "events.duckdb")
            repo.initialize()
            try:
                a = prepare_article(row("a"))
                repo.insert_article(a)
                repo.save_assignment(a, {"decision": "new_event"}, "config", "model")
                stored = repo.read_articles()
                self.assertEqual(stored["a"]["country"], "United States")
                config = MatchConfig(semantic_model=None)
                self.assertEqual(
                    len(repo.find_candidates(prepare_article(row("b")), config, stored)), 1
                )
                self.assertEqual(
                    len(
                        repo.find_candidates(
                            prepare_article(row("c", country="Canada")), config, stored
                        )
                    ),
                    0,
                )
            finally:
                repo.close()

    def test_legacy_not_null_migration_preserves_links(self):
        with TemporaryDirectory() as tmp:
            repo = EventRepository(Path(tmp) / "events.duckdb")
            repo.connection.execute(
                DDL.replace(
                    "province VARCHAR, anchor_published_at",
                    "province VARCHAR NOT NULL, anchor_published_at",
                )
            )
            a = prepare_article(row("a", province="Hà Nội", country="Vietnam", region="Hà Nội"))
            repo.insert_article(a)
            repo.save_assignment(a, {"decision": "new_event"}, "config", "model")
            repo.connection.execute(
                "CREATE INDEX event_province_time ON accident_events(province,anchor_published_at)"
            )
            repo.initialize()
            self.assertEqual(
                repo.connection.execute("select count(*) from event_articles").fetchone()[0], 1
            )
            b = prepare_article(row("b"))
            repo.insert_article(b)
            repo.save_assignment(b, {"decision": "new_event"}, "config", "model")
            self.assertEqual(repo.counts()["accident_events"], 2)
            repo.close()


if __name__ == "__main__":
    unittest.main()
