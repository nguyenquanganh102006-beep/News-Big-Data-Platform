import json
import unittest

import polars as pl

from news_platform.extraction.accident import extract_accident, extract_frame


def extract(title, description=None, content=None, **kwargs):
    return extract_accident(title, description, content, language="en", **kwargs)


class EnglishExtractionTests(unittest.TestCase):
    def test_counts_and_repeat_not_sum(self):
        r = extract(
            "Four killed, three injured in bus collision",
            "Four people were killed and three were injured.",
            "The crash killed four people. Three people suffered injuries.",
        )
        self.assertEqual((r.fatalities, r.injuries), (4, 3))
        self.assertEqual(
            extract("Head-on collision between two motorcycles kills four").fatalities, 4
        )

    def test_pickup_truck_one_vehicle_class(self):
        r = extract("Bus collides with pickup truck")
        self.assertEqual(set(r.vehicles), {"xe buýt", "ô tô"})

    def test_responders_not_crash_participants(self):
        r = extract(
            "Car hits tree",
            content="Fire trucks and ambulances arrived after the crash. Police cars responded to the crash scene.",
        )
        self.assertEqual(r.vehicles, ["ô tô"])
        r = extract("Ambulance collided with a car while responding to an emergency")
        self.assertIn("xe cứu thương", r.vehicles)

    def test_ages_are_not_casualties(self):
        r = extract("Woman, 21, dies in car crash", "A 25-year-old driver was injured.")
        self.assertEqual((r.fatalities, r.injuries), (1, 1))
        self.assertEqual(extract("Cyclist, 84, dies after crash").fatalities, 1)

    def test_including_children_not_added(self):
        r = extract("13 family members, including four children, killed in SUV collision")
        self.assertEqual(r.fatalities, 13)
        self.assertEqual(extract("Four of family killed in car crash").fatalities, 4)

    def test_ranges_and_lower_bounds_not_exact(self):
        for title in [
            "At least 13 killed in crash",
            "Two or three killed in collision",
            "2-3 killed in crash",
        ]:
            with self.subTest(title=title):
                self.assertIsNone(extract(title).fatalities)
                self.assertIn("approximate_fatalities", extract(title).review_reasons)

    def test_missing_is_not_zero(self):
        self.assertIsNone(extract("Truck crashes into wall").fatalities)
        r = extract("Truck crashes into wall", "No one was killed and no injuries were reported.")
        self.assertEqual((r.fatalities, r.injuries), (0, 0))
        self.assertIsNone(extract("Car crash", "No serious injuries were reported.").injuries)

    def test_explicit_total_update_and_conflicts(self):
        r = extract("Two killed in crash", "One more died; the death toll rose to three.")
        self.assertEqual(r.fatalities, 3)
        r = extract("Two killed in crash", content="Three people were killed in the collision.")
        self.assertIsNone(r.fatalities)
        self.assertIn("conflicting_fatalities", r.review_reasons)

    def test_scene_deaths_are_subset_of_total(self):
        r = extract(
            "Four killed in car collision",
            content="Three people died on impact. One more died in hospital.",
        )
        self.assertEqual(r.fatalities, 4)

    def test_historical_statistics_and_ads_not_primary_counts(self):
        r = extract(
            "Woman killed by bus",
            content="<p>A woman died after a bus struck her.</p>"
            "<p>According to the National Highway Traffic Safety Administration, 40,901 people died in crashes in 2023.</p>"
            "<h2>Legal Help</h2><p>If you or a loved one has been injured, our truck accident attorneys can help.</p>",
        )
        self.assertEqual(r.fatalities, 1)
        self.assertIsNone(r.injuries)
        self.assertNotIn("xe tải", r.vehicles)

    def test_linked_related_case_not_current_case(self):
        r = extract(
            "Woman injured in car crash",
            content="<p>A woman was injured in the car crash.</p>"
            '<p>As we reported, <a href="/other">three people killed in another crash</a>.</p>',
        )
        self.assertIsNone(r.fatalities)
        self.assertEqual(r.injuries, 1)

    def test_unconfirmed_later_death_not_an_update(self):
        r = extract(
            "One killed, another injured in car crash",
            content="It does not indicate whether the injured person in this crash later died; authorities have not provided an update.",
        )
        self.assertEqual((r.fatalities, r.injuries), (1, 1))
        self.assertNotIn("injury_status_updated", r.review_reasons)

    def test_scooter_rider_death_in_body(self):
        r = extract(
            "Rider on electric scooter receives fatal injuries after car crash",
            content="Police were notified that the scooter rider had died as a result of injuries sustained in the crash.",
        )
        self.assertEqual(r.fatalities, 1)

    def test_role_pair_and_same_person(self):
        self.assertEqual(extract("Driver and passenger killed in crash").fatalities, 2)
        self.assertEqual(extract("Detective and father killed in crash").fatalities, 1)

    def test_nationalities_and_fatal_injuries(self):
        self.assertEqual(extract("Three Malayalis killed in car collision").fatalities, 3)
        self.assertEqual(extract("Rider receives fatal injuries after car crash").fatalities, 1)
        self.assertEqual(extract("Woman suffers life-threatening injuries after crash").injuries, 1)

    def test_multiple_events_never_one_total(self):
        for title in [
            "Police blotter: two killed, four injured",
            "Three killed in separate bike crashes",
            "Five killed in Queensland road crashes",
        ]:
            r = extract(title)
            self.assertIsNone(r.fatalities)
            self.assertIsNone(r.injuries)
            self.assertIn("multiple_events_in_article", r.review_reasons)

    def test_foreign_scene_not_a_vietnamese_province(self):
        r = extract(
            "Two injured in Novato, California",
            content="The driver was from Nevada. She was treated at a hospital in Arizona.",
        )
        self.assertEqual((r.region, r.country), ("California", "United States"))
        self.assertIsNone(r.province)
        self.assertNotIn("Nevada", r.location_text)

    def test_road_and_county(self):
        r = extract("[11-27-2026] Riverside County, CA - Four injured in crash on Highway 18")
        self.assertEqual(r.region, "California")
        self.assertIn("Highway 18", r.road)

    def test_explicit_city_and_lowercase_district(self):
        r = extract("Bus crashes In the city of Novato, California")
        self.assertEqual((r.city, r.region), ("Novato", "California"))
        r = extract("Bus crashes in Baramulla district")
        self.assertEqual(r.district, "Baramulla")
        r = extract("Car crashes at California Street")
        self.assertIsNone(r.region)
        self.assertIsNone(r.country)
        self.assertIn("missing_country", r.review_reasons)

    def test_dates_and_time_are_event_evidence(self):
        r = extract(
            "Car crash in Berkeley",
            "The crash occurred on November 26, 2026 at 9:00 p.m.",
            published_at="2026-11-29T02:00:00+00:00",
        )
        self.assertEqual(r.incident_date, "2026-11-26")
        self.assertIn("9:00", r.incident_time_text)
        self.assertIsNone(
            extract("Car crash on Monday", published_at="2026-11-29T02:00:00+00:00").incident_date
        )

    def test_dateline_not_event_date(self):
        r = extract(
            "Car crash in Berkeley",
            "BERKELEY, CALIFORNIA (November 27, 2026): A car crash occurred on November 26, 2026.",
        )
        self.assertEqual(r.incident_date, "2026-11-26")
        self.assertIsNone(
            extract(
                "[11-27-2026] Car crash in Berkeley", published_at="2026-11-27T12:00:00Z"
            ).incident_date
        )

    def test_official_announcement_date_not_event_date(self):
        r = extract(
            "Car crash", "On November 29, 2026 police said a car crashed on November 26, 2026."
        )
        self.assertEqual(r.incident_date, "2026-11-26")
        r = extract_accident(
            "Xe máy va chạm",
            "Ngày 29/11, công an cho biết vụ tai nạn xảy ra tối 28/11.",
            published_at="2026-11-29T01:00:00Z",
        )
        self.assertEqual(r.incident_date, "2026-11-28")
        r = extract(
            "Car crash",
            "The crash occurred on December 30, 2027.",
            published_at="2026-11-29T12:00:00Z",
        )
        self.assertIsNone(r.incident_date)

    def test_mixed_frame_dispatch_and_evidence(self):
        f = pl.DataFrame(
            {
                "title": ["Two killed in bus crash", "Xe tải va chạm, hai người tử vong"],
                "language": ["en", "vi"],
            }
        )
        r = extract_frame(f)
        self.assertEqual(r["fatalities"].to_list(), [2, 2])
        self.assertTrue(all(json.loads(s).get("fatalities") for s in r["evidence_json"]))
        self.assertEqual(f.columns, ["title", "language"])

    def test_vietnamese_event_date(self):
        r = extract_accident(
            "Xe máy va chạm tại Hà Nội",
            "Vụ tai nạn xảy ra sáng 28/11.",
            published_at="2026-11-29T01:00:00Z",
        )
        self.assertEqual(r.incident_date, "2026-11-28")
        self.assertEqual(r.country, "Vietnam")

    def test_unsupported_language_not_vietnamese(self):
        r = extract_accident("Two killed in bus crash", language="unknown")
        self.assertIsNone(r.fatalities)
        self.assertIn("unsupported_extraction_language", r.review_reasons)


if __name__ == "__main__":
    unittest.main()
