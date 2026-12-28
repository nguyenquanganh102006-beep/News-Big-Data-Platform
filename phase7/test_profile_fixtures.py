from pathlib import Path
import tempfile
import unittest

from phase7.profile_fixtures import describe, frozen, select


def row(key, hour):
    return dict(article_key=key, pub_date=f"2026-12-01T{hour:02}:00:00+00:00",
                title="news", description="", content="", source="fixture", language="en")


class ProfileFixturesTest(unittest.TestCase):
    def test_keeps_repeats_and_original_arrival_order(self):
        rows = [row("a", 1), row("b", 3), row("c", 3), row("a", 4)]
        self.assertEqual(select(rows, 2), [rows[0], rows[2], rows[3]])
        with self.assertRaises(ValueError):
            select(rows, 4)

    def test_distinct_labels_and_events_do_not_count_repeats(self):
        rows = [row("a", 4), row("b", 3), row("a", 4), row("x", 5)]
        data = describe(rows, b"[]", {"a": "accident", "b": "accident"}, {"a": 123, "b": 123})
        self.assertEqual(data["key_labels"], {"accident": 2, "unknown": 1})
        self.assertEqual(data["out_of_order_over_5min_after_partition"], 1)
        self.assertEqual(data["reference_keys_in_multi_article_events"], 2)
        self.assertEqual(data["reference_multi_article_events"], 1)
        self.assertEqual(data["repeat_observations"], 1)
        self.assertEqual(data["same_text_across_keys_excess"], 2)

    def test_frozen_files_cannot_be_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "fixture"
            frozen(path, b"1")
            frozen(path, b"1")
            with self.assertRaises(ValueError):
                frozen(path, b"2")
            self.assertEqual(path.read_bytes(), b"1")
