"""Check ordered duplicate assignments across partition boundaries."""
from unittest import TestCase

import polars as pl

from preprocessors.content_dedup import detect_duplicate_articles
from scripts.phase2_features import bind, features
from scripts.phase2_storage import silver_bytes, silver_frame


class PartitionTest(TestCase):
    def test_features_keep_ordered_decisions(self):
        class Split:
            def map(self, rows):
                return list(map(features, rows[:2])) + list(map(features, rows[2:]))

        text = "Crash on Interstate 42 in Nevada leaves two people hurt"
        frame = pl.DataFrame(dict(
            article_key=list("abcdef"), source=list("abcabc"),
            title=[text, None, text, text, "Va chạm trên quốc lộ 1", text],
            description=[text, None, text, text, "Hà Nội", text],
            content=[text, "", text, "three killed", None, text],
            language=["en"]*4+["vi","en"],
            pub_date=[f"2026-10-17T0{h}:00:00+00:00" for h in [2,1,0,3,4,5]]))
        baseline = detect_duplicate_articles(frame)
        self.assertTrue(baseline["is_duplicate"].any())
        self.assertTrue(baseline.equals(bind(Split())(frame)))

    def test_orc_roundtrip(self):
        frame = pl.DataFrame(dict(k=[None, None], values=[[1], []],
                                  t=[1234567, None])).with_columns(
            pl.col("t").cast(pl.Datetime("us", "UTC")))
        restored = silver_frame(silver_bytes(frame), frame.schema)
        self.assertEqual(frame.schema, restored.schema)
        self.assertTrue(frame.equals(restored))
