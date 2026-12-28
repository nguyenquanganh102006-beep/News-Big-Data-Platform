from datetime import timedelta
from unittest import TestCase

import polars as pl

from phase7.profile_history import CUTOFF, fresh, select


class HistoryTests(TestCase):
    def setUp(self):
        recent = CUTOFF - timedelta(days=1)
        old = CUTOFF - timedelta(days=8)
        self.frames = {
            "catalog": pl.DataFrame({"article_key": list("abcdefg"),
                                     "pub_date": [recent, old, recent, CUTOFF, None, recent, recent]}),
            "articles": pl.DataFrame({"article_key": list("abcg"),
                                      "published_at": [recent, old, recent, CUTOFF]}),
            "links": pl.DataFrame({"article_key": ["a", "b"], "event_id": ["x", "x"]}),
            "events": pl.DataFrame({"event_id": ["x"], "anchor_article_key": ["b"], "article_count": [2]}),
            "reviews": pl.DataFrame({"article_key": ["c", "g"]}),
            "extracted": pl.DataFrame({"article_key": list("abcg")}),
        }

    def test_no_partial_event_or_missing_and_future_publication(self):
        keys, rows = select(self.frames, set(), 7)
        self.assertEqual(keys, ["c", "f"])
        self.assertEqual(rows, dict(articles=1, events=0, reviews=1, links=0, catalog=2, extracted=1))
        keys, rows = select(self.frames, set(), None)
        self.assertEqual(keys, ["b", "a", "c", "f"])
        self.assertEqual(rows["events"], 1)

    def test_live_member_excludes_entire_event(self):
        keys, _ = select(self.frames, {"b"}, None)
        self.assertEqual(keys, ["c", "f"])

    def test_invalid_anchor_rejected(self):
        self.frames["events"] = self.frames["events"].with_columns(anchor_article_key=pl.lit("c"))
        with self.assertRaisesRegex(ValueError, "membership"):
            select(self.frames, set(), None)

    def test_unassigned_article_rejected(self):
        self.frames["reviews"] = self.frames["reviews"].head(1)
        with self.assertRaisesRegex(ValueError, "assignment"):
            select(self.frames, set(), None)

    def test_fixture_drift(self):
        with self.assertRaisesRegex(ValueError, "checksum"):
            fresh(b"[]")
