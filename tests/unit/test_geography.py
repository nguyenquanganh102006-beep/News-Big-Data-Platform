import unittest

from news_platform.extraction.english import extract_english


class GeographyTests(unittest.TestCase):
    def test_unique_country_and_traceable_city_id(self):
        r = extract_english("Car crashes in Nanaimo")
        self.assertEqual((r.country, r.region, r.city), ("Canada", None, "Nanaimo"))
        self.assertTrue(r.evidence["geonames_ids"])
        self.assertIn("geonames-country-v2", r.evidence["country"][0])

    def test_same_country_city_homonyms_do_not_invent_region(self):
        r = extract_english("Car crashes in Newcastle")
        self.assertIsNone(r.country)

    def test_cross_country_homonyms_remain_unknown(self):
        for city in ("London", "Birmingham", "Springfield", "Auburn", "Washington", "Ontario"):
            with self.subTest(city=city):
                self.assertIsNone(extract_english(f"Car crashes in {city}").country)

    def test_city_plus_province_resolves_country(self):
        r = extract_english("Car crashes in London, Ontario")
        self.assertEqual((r.country, r.city, r.region), ("Canada", "London", "Ontario"))

    def test_city_plus_ambiguous_state_code(self):
        r = extract_english("Car crashes in Auburn, WA")
        self.assertEqual((r.country, r.city, r.region), ("United States", "Auburn", "Washington"))

    def test_canadian_title_code_and_agency(self):
        r = extract_english("Nanaimo RCMP looking for driver following hit-and-run collision (BC)")
        self.assertEqual((r.country, r.region), ("Canada", "British Columbia"))

    def test_road_hospital_and_victim_origin_are_not_scene(self):
        self.assertIsNone(extract_english("Car crashes at California Street").country)
        r = extract_english(
            "Car crashes on a motorway",
            content="The driver was from Nanaimo. She was treated at a hospital in London.",
        )
        self.assertIsNone(r.country)

    def test_unrelated_body_scene_cannot_replace_title(self):
        r = extract_english(
            "Car crashes in Birmingham",
            content="In a separate incident, a truck crashed in Nanaimo.",
        )
        self.assertIsNone(r.country)

    def test_multi_incident_clears_inferred_geography(self):
        r = extract_english("Three injured in separate crashes in Nanaimo")
        self.assertIsNone(r.country)
        self.assertIsNone(r.city)

    def test_conflicting_city_and_province_not_forced(self):
        r = extract_english("Car crashes in Nanaimo, Ontario")
        self.assertIsNone(r.country)

    def test_no_city_guessed_from_headline_person_origin(self):
        r = extract_english("Auburn teen injured in motorway crash")
        self.assertIsNone(r.country)

    def test_real_review_false_matches_are_rejected(self):
        titles = [
            "Over 1 million more Honda and Toyota vehicles recalled over risk in crashes",
            "Collision near Mile Marker 131",
            "Car crashes at Long Point Road",
            "Fatal crash between Claussville Road and Lyon Valley Road",
            "Overturned truck on Grand Parkway",
            "Multi-vehicle crash on Ben Franklin Bridge",
            "Car crashes into a home on Rose Hollow Lane",
            "Car crashes into El Palacio de los Jugos restaurant",
            "Crash in Northeast Side",
            "Car crashes on Near West Side",
        ]
        for title in titles:
            with self.subTest(title=title):
                self.assertIsNone(extract_english(title).country)

    def test_person_name_is_not_admin_region(self):
        r = extract_english(
            "Driver charged after crash",
            content="Michael Butler crashed into a home on Rose Hollow Lane.",
        )
        self.assertIsNone(r.country)

    def test_missing_neighborhood_cannot_override_explicit_parent_city(self):
        r = extract_english(
            "SUV crashes into restaurant in Pilsen",
            "An SUV crashed into a restaurant in Chicago's Pilsen neighborhood.",
        )
        self.assertNotEqual(r.country, "Czechia")

    def test_country_lookup_does_not_invent_state_for_neighborhood(self):
        r = extract_english("Car crashes in Lincoln Heights")
        self.assertIsNone(r.region)

    def test_editorial_dateline_does_not_locate_incident(self):
        r = extract_english(
            "Car crashes on a distant highway", "KATHMANDU: A car crashed on a distant highway."
        )
        self.assertIsNone(r.country)

    def test_full_administrative_name_is_not_a_direction(self):
        r = extract_english("Man dies after buggy crash in tragic Northern Territory crash")
        self.assertEqual(r.country, "Australia")

    def test_business_reference_and_interstate_veto(self):
        r = extract_english(
            "I-10 heavy truck crash near Mercury",
            "A heavy truck crashed on the freeway near Mercury.",
        )
        self.assertIsNone(r.country)
        r = extract_english(
            "Car crash outside a restaurant",
            "A car collision occurred at El Palacio de los Jugos, located on a street.",
        )
        self.assertIsNone(r.country)

    def test_country_name_is_not_reported_as_a_city(self):
        r = extract_english("Monster truck crashes into crowd in Colombia")
        self.assertEqual(r.country, "Colombia")
        self.assertIsNone(r.city)

    def test_country_and_state_names_are_ambiguous_without_context(self):
        for name in ("Georgia", "Jersey", "South Jersey"):
            with self.subTest(name=name):
                self.assertIsNone(extract_english(f"Car crashes in {name}").country)

    def test_wedding_destination_is_not_crash_scene(self):
        r = extract_english(
            "Car crashes on an unnamed road",
            content="The family was returning after attending a wedding in Lakhimpur when their car crashed.",
        )
        self.assertIsNone(r.country)

    def test_explicit_county_resolves_missing_small_town(self):
        r = extract_english("Pedestrian struck by car in Warminster, Bucks County")
        self.assertEqual(
            (r.country, r.city, r.region), ("United States", "Warminster", "Pennsylvania")
        )
        r = extract_english(
            "Crash in Hockley",
            "The Harris County Sheriff's Office is investigating a deadly crash in Hockley.",
        )
        self.assertEqual(r.country, "United States")

    def test_neighborhoods_do_not_default_to_distant_town(self):
        r = extract_english("Miami police investigate crash in Overtown")
        self.assertNotEqual(r.country, "United Kingdom")
        r = extract_english(
            "Man hit by car on Chicago's Northwest Side",
            "A man was hit by an SUV in North Park on Chicago's Northwest Side.",
        )
        self.assertEqual(r.country, "United States")

    def test_county_name_is_not_a_compass_direction(self):
        r = extract_english("Crash on Palmetto Expressway in Northwest Miami-Dade")
        self.assertEqual((r.country, r.region), ("United States", "Florida"))

    def test_admin_phrase_does_not_invent_city_and_workplace_is_ignored(self):
        r = extract_english(
            "Four killed in Baramulla road accident",
            "Four people died in a road accident in Jammu and Kashmir's Baramulla district.",
        )
        self.assertNotEqual(r.city, "Jammu")
        r = extract_english(
            "Mangaluru police investigate fatal crash",
            content="A car crashed on a road in Mangaluru.The deceased worked in Bengaluru.",
        )
        self.assertEqual(r.city, "Mangaluru")
        self.assertNotIn("Bengaluru", r.location_text or "")

    def test_title_case_incident_modifiers_are_not_part_of_place(self):
        r = extract_english("Two Killed in Victorville Head-On Crash")
        self.assertEqual((r.country, r.city), ("United States", "Victorville"))

    def test_agency_city_is_not_a_second_incident_location(self):
        r = extract_english("Paris police investigate hit-and-run in Brussels")
        self.assertIsNone(r.country)

    def test_possessive_county_does_not_create_city(self):
        r = extract_english("Two workers injured in crash in Queen Anne's County")
        self.assertEqual((r.country, r.region), ("United States", "Maryland"))
        self.assertIsNone(r.city)

    def test_collins_is_not_a_collision_predicate(self):
        r = extract_english(
            "Coach discusses performance",
            content="With that kind of smoke, what other fires might be burning around Fort Collins?",
        )
        self.assertIsNone(r.country)
        self.assertNotIn("va_cham", r.incident_types)


if __name__ == "__main__":
    unittest.main()
