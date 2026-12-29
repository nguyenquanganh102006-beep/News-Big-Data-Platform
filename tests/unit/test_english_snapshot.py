from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import polars as pl
from news_platform.common.local_orc import read_frame, write_frame

import scripts.maintenance.clean_english_rss_snapshot as module


class EnglishSnapshotTests(unittest.TestCase):
    def test_long_comment_cannot_replace_parent_article(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            rss = root / "rss/run"
            rss.mkdir(parents=True)
            source = rss / "example.org.orc"
            frame = pl.DataFrame(
                [
                    {
                        "url": "https://example.org/incident/",
                        "title": "Bus collided with a car",
                        "description": "Police attended the crash.",
                        "content": "",
                        "source_domain": "example.org",
                        "feed_url": "https://example.org/feed/",
                        "published_at": "2026-11-29T00:00:00Z",
                    },
                    {
                        "url": "https://example.org/incident/#comment-12",
                        "title": "Comment on Bus collided with a car by Jane",
                        "description": "Thank you. " * 200,
                        "content": "An unrelated comment. " * 300,
                        "source_domain": "example.org",
                        "feed_url": "https://example.org/comments/feed/",
                        "published_at": "2026-11-29T01:00:00Z",
                    },
                    {
                        "url": "https://example.org/second/",
                        "title": "Another car crash reported",
                        "description": "Police attended a collision.",
                        "content": "",
                        "source_domain": "example.org",
                        "feed_url": "https://example.org/comments/feed/",
                        "published_at": "2026-11-29T02:00:00Z",
                    },
                ]
            )
            write_frame(frame, source)
            before = source.read_bytes()
            clean, summary = module.build_snapshot(root / "rss", root / "out")
            self.assertEqual(clean.height, 2)
            self.assertEqual(clean["title"][0], "Bus collided with a car")
            self.assertTrue(clean["prefilter_keep"][0])
            self.assertEqual(summary["comment_snapshot_rows"], 1)
            self.assertEqual(read_frame(root / "out/comment_quarantine.orc").height, 1)
            self.assertEqual(source.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
