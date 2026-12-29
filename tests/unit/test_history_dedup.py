import unittest
import polars as pl
from news_platform.preprocessing.history_dedup import history_duplicates


class HistoryDedupTests(unittest.TestCase):
    def frame(self):
        return pl.DataFrame(
            [
                dict(
                    article_key=key,
                    source="abcnews.com",
                    language="en",
                    title="Two people injured in a road crash",
                    description="Two people were injured after a car hit a tree.",
                    pub_date=date,
                )
                for key, date in [
                    ("a", "2026-01-01T23:00:00Z"),
                    ("b", "2026-01-02T22:00:00Z"),
                    ("c", "2026-01-03T21:00:00Z"),
                    ("undated", None),
                ]
            ]
        )

    def test_day_boundary_and_duplicate_chain_retain_evidence(self):
        result = history_duplicates(self.frame(), partition_threshold=1)
        rows = {row["article_key"]: row for row in result.to_dicts()}
        self.assertEqual(set(rows), {"a", "b", "c", "undated"})
        self.assertTrue(rows["b"]["is_duplicate"])
        self.assertEqual(rows["b"]["duplicate_of_article_key"], "a")
        self.assertFalse(rows["c"]["is_duplicate"])
        self.assertEqual(rows["c"]["duplicate_status"], "candidate")
        self.assertFalse(rows["undated"]["is_duplicate"])

    def test_normal_small_corpus_uses_existing_algorithm(self):
        result = history_duplicates(self.frame())
        self.assertFalse(result["duplicate_algorithm"].str.contains("daily-context").any())


if __name__ == "__main__":
    unittest.main()
