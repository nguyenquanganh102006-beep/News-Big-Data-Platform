import unittest

from scripts.phase1_codec import CODECS, decode, encode, layout, overlaps


def record(i, source, date):
    return dict(id=f"{source}.parquet:{i}", url_id="url", article_key="key",
                language="vi", published_at=date, captured_at=date,
                article={"source": source, "title": "Bản tin", "description": None,
                         "content": "", "extra": {"a": [True, 1]}})


class StorageCodecTests(unittest.TestCase):
    def setUp(self):
        self.rows = [record(0, "a", "2026-10-17T23:59:59+00:00"),
                     record(1, "a", "2026-10-18T00:00:00+00:00"),
                     record(0, "b", "2026-10-18T01:00:00+00:00")]
        del self.rows[1]["article"]["description"]
        self.rows[2]["article"]["description"] = "first\nsecond"

    def test_lossless_all_formats(self):
        for fmt in CODECS:
            with self.subTest(fmt=fmt):
                blob = encode(self.rows, fmt)
                self.assertIsInstance(blob, bytes)
                self.assertEqual(decode(blob, fmt), self.rows)

    def test_layouts_and_pruning(self):
        for mode, n in dict(small=2, compact=1, day=2, hour=3).items():
            groups = dict(layout(self.rows, mode))
            self.assertEqual(len(groups), n)
            self.assertCountEqual(sum(groups.values(), []), self.rows)
            subset = [r for stem, rows in groups.items()
                      if overlaps("prefix/" + stem, "2026-10-18T00:00:00Z", "2026-10-18T01:00:00Z")
                      for r in rows]
            if mode == "hour":
                self.assertEqual(subset, self.rows[1:2])
            elif mode == "day":
                self.assertEqual(subset, self.rows[1:])
            else:
                self.assertCountEqual(subset, self.rows)

    def test_reject_unknown_format_and_fields(self):
        with self.assertRaises(ValueError):
            encode(self.rows, "zip")
        with self.assertRaises(ValueError):
            encode([dict(self.rows[0], unknown=1)], "orc")
