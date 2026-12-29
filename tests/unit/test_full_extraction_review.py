import unittest
import polars as pl

from news_platform.extraction.accident import extract_accident, extract_frame


def en(title, description=None, content=None, **kw):
    return extract_accident(title, description, content, language="en", **kw)


class FullExtractionReviewTests(unittest.TestCase):
    def test_school_grade_is_not_a_death_count(self):
        for grade in (9, 12):
            with self.subTest(grade=grade):
                self.assertEqual(
                    extract_accident(f"Nữ sinh lớp {grade} tử vong sau va chạm xe tải").fatalities,
                    1,
                )

    def test_child_age_and_travel_role(self):
        self.assertEqual(extract_accident("Bé trai 3 tuổi bị xe tải tông tử vong").fatalities, 1)
        self.assertEqual(
            extract_accident("Người phụ nữ đi xe máy tử vong sau va chạm xe tải").fatalities, 1
        )

    def test_sequential_crashes_not_a_casualty_update(self):
        r = extract_accident(
            "Người đàn ông bị ô tô tông tử vong",
            "Xe tải phanh gấp, sau đó ô tô con tông người đàn ông tử vong.",
        )
        self.assertEqual(r.fatalities, 1)

    def test_daily_roundup_not_scalar(self):
        r = extract_accident(
            "Tai nạn giao thông 3/6: Xe tải lật, một người tử vong",
            "Xe tải lật ở Huế, một người tử vong; Va chạm xe máy, 2 người bị thương.",
        )
        self.assertIsNone(r.fatalities)
        self.assertIsNone(r.injuries)
        self.assertIsNone(r.province)
        self.assertIsNone(r.incident_date)
        self.assertIn("multiple_events_in_article", r.review_reasons)

    def test_related_closing_marker_and_statistics(self):
        r = extract_accident(
            "Một người chết, ba người bị thương ở Quảng Trị",
            content="Vụ va chạm khiến 1 người chết và 3 người bị thương.\nNguyên nhân đang được điều tra./.\n"
            "So với năm trước, giảm 13 người chết và 2 người bị thương.",
        )
        self.assertEqual((r.fatalities, r.injuries), (1, 3))

    def test_subgroup_not_total_and_grade_zero(self):
        r = extract_accident(
            "Tám người chết, 15 người bị thương",
            "Vụ tai nạn khiến 8 người chết và 15 người bị thương, trong đó có 2 người bị thương nặng.",
        )
        self.assertEqual((r.fatalities, r.injuries), (8, 15))
        r = extract_accident(
            "Xe máy va chạm", "Không có thương vong. Không gây thiệt hại về người."
        )
        self.assertEqual((r.fatalities, r.injuries), (0, 0))

    def test_severe_subset_of_approximate_total(self):
        r = extract_accident(
            "Tai nạn xe buýt", "Gần 20 người bị thương, trong đó có 5 người bị thương nặng."
        )
        self.assertIsNone(r.injuries)
        self.assertIn("approximate_injuries", r.review_reasons)

    def test_coordinated_singular_and_two_children(self):
        r = extract_accident("Ba người tử vong", "Người phụ nữ cùng 2 bé tử vong tại chỗ.")
        self.assertEqual(r.fatalities, 3)

    def test_initial_fatal_trauma_not_current_injured(self):
        r = extract_accident(
            "Hai người tử vong sau va chạm",
            content="Cú va chạm khiến 2 nạn nhân bị chấn thương nghiêm trọng và tử vong tại chỗ.",
        )
        self.assertIsNone(r.injuries)
        r = en(
            "One dead in crash", content="The person suffered serious injuries. They later died."
        )
        self.assertIsNone(r.injuries)
        r = en(
            "Woman dies in crash", content="A woman sustained severe injuries and died on the spot."
        )
        self.assertIsNone(r.injuries)
        r = extract_accident(
            "Một người chết", "Người đàn ông bị thương nặng, sau đó tử vong ở bệnh viện."
        )
        self.assertIsNone(r.injuries)
        r = extract_accident("Hai người bị thương, một người chết")
        self.assertEqual((r.fatalities, r.injuries), (1, 2))

    def test_explicit_other_injury_not_deceased_driver(self):
        r = extract_accident(
            "Một người chết, một người bị thương",
            "Một người bị thương, một người khác tử vong tại chỗ.",
        )
        self.assertEqual((r.fatalities, r.injuries), (1, 1))
        r = en(
            "One killed in crash",
            content="The driver sustained serious injuries. A passenger was identified. He later died at the scene.",
        )
        self.assertEqual(r.injuries, 1)

    def test_vietnamese_road_boundaries(self):
        r = extract_accident(
            "Tai nạn trên cao tốc Pháp Vân - Cầu Giẽ",
            "Tai nạn trên đường Hồ Chí Minh đoạn qua xã Nhân Cơ.",
        )
        self.assertIn("cao tốc Pháp Vân - Cầu Giẽ", r.road)
        self.assertNotIn("đoạn", r.road)
        self.assertIsNone(extract_accident("Tai nạn trên đường đi khám bệnh").road)

    def test_published_at_reference_fallback(self):
        f = pl.DataFrame(
            {
                "title": ["Man dies in crash"],
                "description": ["The crash occurred on Nov. 18."],
                "language": ["en"],
                "published_at": ["2026-11-29T10:00:00Z"],
            }
        )
        self.assertEqual(extract_frame(f)["incident_date"][0], "2026-11-18")

    def test_hyphen_dateline_not_event_date(self):
        r = en(
            "Injury crash",
            "Clinton Township, NJ (November 27, 2026) – A collision injured one person on Thursday, November 26.",
            published_at="2026-11-27T18:00:00Z",
        )
        self.assertEqual(r.incident_date, "2026-11-26")

    def test_news_agency_dateline_and_video_release(self):
        r = en(
            "Car crash",
            "Srinagar, Nov 28 (SocialNews.XYZ) Four people died in a crash on Friday night.",
            published_at="2026-11-28T02:00:00Z",
        )
        self.assertIsNone(r.incident_date)
        r = en(
            "Car crash",
            "The crash occurred on November 3, 2026.",
            "Police released video of the crash on November 24.",
            published_at="2026-11-25T12:00:00Z",
        )
        self.assertEqual(r.incident_date, "2026-11-03")

    def test_english_historical_and_uncertain_injuries(self):
        r = en(
            "One killed in crash",
            content="Police have not said whether the pickup driver was hurt. A crash injured three people in August.",
        )
        self.assertIsNone(r.injuries)

    def test_coordinated_injured_child_and_adult(self):
        r = en(
            "Woman killed, child hurt in crash",
            content="A child and an adult woman were injured in the crash.",
        )
        self.assertEqual(r.injuries, 2)

    def test_lifecycle_current_primary_count(self):
        r = en(
            "Four killed in crash",
            "Four people were killed and an 11-year-old girl was injured.",
            "Five people sustained injuries. Four of them succumbed to their injuries.",
        )
        self.assertEqual((r.fatalities, r.injuries), (4, 1))

    def test_bicyclist_and_singular_someone(self):
        self.assertEqual(en("Bicyclist, 20, severely injured in crash").injuries, 1)
        self.assertEqual(
            en("Deadly crash", "Police confirmed someone died in the crash.").fatalities, 1
        )

    def test_unquantified_subsequent_update(self):
        r = en(
            "One injured in crash",
            content="Subsequent updates confirmed multiple passengers suffered serious injuries.",
        )
        self.assertIsNone(r.injuries)
        self.assertIn("unquantified_injuries", r.review_reasons)

    def test_roads_not_agency_or_bare_numbers(self):
        r = en(
            "Crash on US 101",
            "California Highway Patrol reported a crash on US 101 at milepost 5.",
            "The crash diverted traffic via First Avenue.",
        )
        self.assertIn("US 101", r.road)
        self.assertNotIn("California Highway", r.road)
        self.assertNotIn("First Avenue", r.road)
        self.assertNotIn(" /  5", r.road)

    def test_state_codes_and_ampersand_locality(self):
        r = en("Four killed in crash in J&K’s Baramulla district")
        self.assertIn("J&K", r.location_text)
        r = en("Postmans Ridge, QLD: Four killed in car crash")
        self.assertEqual((r.country, r.region), ("Australia", "Queensland"))
        r = en("Car crash in Perth, WA")
        self.assertEqual((r.country, r.region), ("Australia", "Western Australia"))
        self.assertIsNone(en("Car crash in WA").region)

    def test_emotive_phrase_not_injury(self):
        r = extract_accident("Người đàn ông tử vong thương tâm sau va chạm")
        self.assertEqual(r.fatalities, 1)
        self.assertIsNone(r.injuries)

    def test_description_lifecycle_does_not_restore_initial_injury(self):
        r = en(
            "One dead in crash",
            "One person died after a crash. The person suffered serious injuries. They later died.",
        )
        self.assertEqual(r.fatalities, 1)
        self.assertIsNone(r.injuries)

    def test_severe_injuries_are_subset_of_explicit_total(self):
        r = en(
            "Four injured in crash",
            "Four people sustained injuries.",
            "Two people sustained serious injuries and were airlifted. Two other individuals sustained moderate injuries.",
        )
        self.assertEqual(r.injuries, 4)

    def test_upstream_excluded_not_extracted(self):
        f = pl.DataFrame(
            {
                "title": ["Concert at Hưng Yên"],
                "language": ["vi"],
                "accident_label": ["not_accident"],
            }
        )
        r = extract_frame(f).row(0, named=True)
        self.assertIsNone(r["province"])
        self.assertIsNone(r["fatalities"])
        self.assertIn("upstream_scope_excluded", r["review_reasons"])


if __name__ == "__main__":
    unittest.main()
