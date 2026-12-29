import unittest

import polars as pl

from news_platform.classification.classifier import classify_article
from news_platform.classification.run import filter_frame


class ScopeClassifierTests(unittest.TestCase):
    def test_rss_road_reports(self):
        for title in (
            "Four killed as motorcycles collide in head-on collision",
            "Three die after truck overturns onto auto-rickshaw",
            "Woman dies in car crash after police pursuit - man arrested",
            "Nine killed as bus collides with pickup truck in Honduras",
            "Thirteen killed as speeding SUV rams into heavy vehicle, PM announces ex-gratia",
        ):
            with self.subTest(title=title):
                self.assertEqual(classify_article(title, language="en").label, "accident")

    def test_exclusions_and_missing_evidence(self):
        for title, label in (
            ("Driver sentenced after fatal car crash", "not_accident"),
            ("Victim identified after highway crash", "not_accident"),
            ("MotoGP rider injured in crash", "not_accident"),
            ("Plane crashes during landing", "not_accident"),
            ("Where Do Most Drunk Driving Accidents Occur?", "not_accident"),
            ("Government Vehicle Accident: What to Do If a City Vehicle Hits You", "not_accident"),
            ("Motor vehicle accident call proves false in Broadalbin", "not_accident"),
            ("Medical examiner identifies motorcyclist killed in train collision", "not_accident"),
            ("Relatives mourn victims of fuel tanker crash", "not_accident"),
            ("Police blotter for November 25", "uncertain"),
            ("Tractor overturns in village", "uncertain"),
            ("Two injured in accident", "uncertain"),
        ):
            with self.subTest(title=title):
                self.assertEqual(classify_article(title, language="en").label, label)

    def test_direct_three_label_output_no_priority_columns(self):
        frame = pl.DataFrame(
            {
                "title": ["Bus overturns on highway", "Police blotter", "Markets rally"],
                "description": [
                    "",
                    "",
                    "Investors welcomed the central bank decision as shares gained across global markets today.",
                ],
                "language": ["en"] * 3,
            }
        )
        result = filter_frame(frame)
        self.assertEqual(
            result["accident_label"].to_list(), ["accident", "uncertain", "not_accident"]
        )
        self.assertFalse(any(c.startswith("prefilter_") for c in result.columns))

    def test_no_cross_sentence_keyword_pairing(self):
        result = classify_article(
            "Daily briefing", "A plane crash was reported. Electric cars go on sale.", language="en"
        )
        self.assertEqual(result.label, "uncertain")

    def test_regional_and_less_direct_incident_wording(self):
        for title, description in (
            ("Two sedans collide on avenue", ""),
            ("Bicyclist hurt in hit-and-run", ""),
            ("Jeep rolls near bank, driver dies", ""),
            ("Tractor-trailer plows into minivan", ""),
            ("Collision on R618 near village", ""),
            ("Four of family killed in road accident", ""),
            ("Woman killed after trailer veers into oncoming traffic", ""),
            ("Pedestrian critical after early-morning hit", ""),
            ("Suspect arrested after police pursuit ends in crash", ""),
            ("Crash closes road near airport", ""),
            ("Two killed in Daytona road collision", ""),
            ("Driver hurt after car crash outside insurance office", ""),
            (
                "Investigators respond",
                "Police are investigating a crash involving two cars on the road.",
            ),
            ("Cyclist injured", "The cyclist was hurt in a hit–and–run on the highway."),
        ):
            with self.subTest(title=title):
                self.assertNotEqual(
                    classify_article(title, description, language="en").label, "not_accident"
                )

    def test_unexplained_casualties_and_hidden_body_incidents_require_review(self):
        self.assertEqual(
            classify_article(
                "Three dead near village",
                "Officials arrived at the scene this morning and are still establishing what happened to the family.",
                language="en",
            ).label,
            "uncertain",
        )
        self.assertEqual(
            classify_article(
                "Local update",
                "The council released its detailed plans for local spending and the expansion of schools.",
                content="A car crashed into a tree yesterday.",
                language="en",
            ).label,
            "uncertain",
        )
        for lead in (
            "This report contains public information available from local emergency response and law enforcement organizations.",
            "Read the full story for the latest information from the authorities and details about developments.",
        ):
            self.assertEqual(
                classify_article("Latest local update", lead, language="en").label, "uncertain"
            )
        self.assertEqual(
            classify_article(
                "Woman dies saving grandson after being hit by lorry",
                "'You never know when telling someone you love them might be the last chance you have.'",
                content="The grandmother died when a lorry hit her on the road. Her family paid tribute to her.",
                language="en",
            ).label,
            "uncertain",
        )

    def test_secondary_context_does_not_confirm_an_accident(self):
        cases = (
            (
                "Man killed while driving",
                "A man was shot to death while driving his vehicle. His car rolled into a ditch.",
            ),
            (
                "Man killed while driving in Lake City",
                "LAKE CITY, S.C. (WBTW)-- A man was shot to death while driving. His car rolled into a ditch.",
            ),
            ("News headlines for today", "A bus crashed yesterday along the road."),
            ("Crews clean up after storm", "A falling tree hit a car on the street."),
            (
                "Actor breaks silence after Daytona crash",
                "The actor was injured on a practice lap at the speedway.",
            ),
            (
                "PM announces ex-gratia for 13 killed in SUV crash",
                "A car crashed into a truck on the highway.",
            ),
            (
                "Mother shares last text of daughter killed in car",
                "Her daughter was gang-raped before being struck by a truck.",
            ),
        )
        for title, description in cases:
            with self.subTest(title=title):
                self.assertNotEqual(
                    classify_article(title, description, language="en").label, "accident"
                )

    def test_road_reports_survive_place_names_and_exclusion_words(self):
        for place in ("Daytona", "Airport Road", "Insurance Avenue", "Court Street"):
            for vehicle in ("bus", "minivan", "jeep", "motorbike", "sedan", "truck"):
                for event in ("crashes", "overturns", "collides with a tree"):
                    title = f"{vehicle} {event} on {place}, two injured"
                    with self.subTest(title=title):
                        self.assertNotEqual(
                            classify_article(title, language="en").label, "not_accident"
                        )

    def test_vietnamese_conflicting_scope_does_not_drop_rescue_or_actual_impacts(self):
        from unittest.mock import patch
        from news_platform.config import Decision

        cases = (
            ("aggregate_statistics", "Nhiều vụ tai nạn xảy ra", "Ô tô va chạm xe máy trên đường."),
            (
                "followup_excluded",
                "Giải cứu tài xế sau tai nạn giao thông",
                "Tài xế mắc kẹt trong cabin xe tải.",
            ),
            ("object_near_miss", "Mái tôn rơi xuống đường", "Mái tôn kê lên nóc xe tải."),
        )
        for reason, title, content in cases:
            with (
                self.subTest(reason=reason),
                patch(
                    "news_platform.classification.classifier.classify_accident",
                    return_value=Decision("not_accident", reason, ""),
                ),
            ):
                self.assertEqual(classify_article(title, content=content).label, "uncertain")

    def test_vietnamese_uses_existing_scope_classifier(self):
        from news_platform.classification.accident import classify_accident

        title = "Xe tải va chạm xe máy, hai người bị thương"
        self.assertEqual(classify_article(title), classify_accident(title))

    def test_vietnamese_ambiguous_followup_requires_review(self):
        from unittest.mock import patch
        from news_platform.config import Decision

        for title, body in (
            ("Truy bắt xe gây tai nạn rồi bỏ trốn", ""),
            ("Thông tin mới về xe khách rơi xuống vực", "Các bệnh nhân đã nhập viện để điều trị."),
        ):
            with (
                self.subTest(title=title),
                patch(
                    "news_platform.classification.classifier.classify_accident",
                    return_value=Decision("accident", "actual_road_impact", ""),
                ),
            ):
                self.assertEqual(classify_article(title, content=body).label, "uncertain")


if __name__ == "__main__":
    unittest.main()
