from datetime import datetime, timedelta, timezone
import unittest

import polars as pl

from phase6.membership import run


class Membership(unittest.TestCase):
    def setUp(self):
        t = datetime(2026, 1, 1, tzinfo=timezone.utc)
        self.events = pl.DataFrame(dict(event_id=["a", "b", "c"], article_count=[2, 1, 2],
            first_published_at=[t]*3, last_published_at=[t + timedelta(hours=4), t, t + timedelta(hours=73)]))
        self.articles = pl.DataFrame(dict(article_key=list("123456"), language=["vi", "en", None, "vi", "vi", "en"],
            source=list("ABCCCD"), published_at=[t, t + timedelta(hours=4), t, t, t + timedelta(hours=73), None]))
        self.links = pl.DataFrame(dict(article_key=list("12345"), event_id=list("aabcc"),
            decision=["new_event", "matched", "new_event", "new_event", "matched"]))
        self.reviews = pl.DataFrame(dict(article_key=["6"], status=["pending"]))
        self.catalog = self.articles.with_columns(pl.lit(False).alias("is_duplicate"), pl.lit("accident").alias("accident_label"))
        self.ex = pl.DataFrame(dict(article_key=list("123456"), review_reasons=[[], [], ["x"], [], [], []]))

    def results(self):
        return run(self.events, self.articles, self.links, self.reviews, self.catalog, self.ex)

    def test_spans_languages_and_decisions(self):
        data = self.results()
        self.assertEqual(data["F2"]["eligible"], 2)
        self.assertEqual(sum(row["count"] for row in data["F2"]["rows"] if row["level"] == "event"), 3)
        self.assertAlmostEqual(data["F3"]["rows"][0]["mean"], 5/3)
        span = data["F4"]["rows"][5]
        self.assertEqual((span["median"], span["share_4h"], span["over_72h"]), (38.5, .5, 1))
        self.assertEqual(data["F4"]["rows"][-1]["event_id"], "c")
        self.assertEqual([r["articles"] for r in data["G3"]["rows"]], [0, 1, 6, 5, 3, 2, 1])

    def test_linked_pending_overlap(self):
        self.reviews = pl.DataFrame(dict(article_key=["1"], status=["pending"]))
        with self.assertRaises(ValueError):
            self.results()

    def test_wrong_count(self):
        self.events = self.events.with_columns(pl.lit(2).alias("article_count"))
        with self.assertRaises(ValueError):
            self.results()
