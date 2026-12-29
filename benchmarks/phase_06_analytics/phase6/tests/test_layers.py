from datetime import datetime, timezone
import unittest

import polars as pl

from phase6.layers import LOCATION, classify, missing


class LayerTests(unittest.TestCase):
    def test_one_event_two_articles_pending_and_duplicate(self):
        stamp = datetime(2026, 12, 1, tzinfo=timezone.utc)
        catalog = pl.DataFrame(dict(
            article_key=["a", "b", "c", "d", "e", "f"], source=["x"] * 6, language=["en"] * 6,
            pub_date=[stamp] * 5 + [None], is_duplicate=[False] * 4 + [True, False],
            accident_label=["accident"] * 3 + ["uncertain", "accident", "not_accident"]))
        links = pl.DataFrame(dict(article_key=["a", "b"], event_id=[1, 1]))
        f1, g2 = classify(catalog, links)
        self.assertEqual((f1[0]["articles"], f1[0]["events"], f1[0]["accident_rate"]), (5, 1, .6))
        self.assertEqual(next(row["uncertain_rate"] for row in g2 if row["dimension"] == "source"), .2)
        self.assertEqual(next(row["articles"] for row in f1 if row["month"] == "unknown"), 1)
        with self.assertRaises(ValueError):
            classify(catalog, pl.concat([links, links]))

    def test_null_is_missing_but_zero_is_known(self):
        events = pl.DataFrame(dict(
            location_full=["", "City"], incident_date=[None, "2026-12-01"],
            vehicles_involved=["[]", '["Car"]'], total_fatalities=[0, None],
            total_injuries=[None, 0], **{k: ["", ""] for k in LOCATION}))
        row = missing(events, "Gold", None)[0]
        for key in ["fatalities", "injuries", "location", "incident_date", "vehicles"]:
            self.assertEqual(row[key + "_missing_rate"], .5)
