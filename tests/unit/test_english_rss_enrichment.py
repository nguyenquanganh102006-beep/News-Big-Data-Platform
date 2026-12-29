import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import polars as pl

import scripts.maintenance.enrich_english_rss_review as module


class EnglishRssEnrichmentTests(unittest.TestCase):
    def test_only_feed_is_requested_and_offline_rebuild_uses_cache(self):
        xml = b"""<rss version="2.0"><channel><title>News</title><item>
        <title>An update from the local authority</title><link>https://example.org/article/</link>
        <pubDate>Sun, 29 Nov 2026 07:00:00 GMT</pubDate><category>Road accidents</category>
        <description>Local officials have provided additional information for residents.</description>
        </item></channel></rss>"""
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            registry = root / "registry.json"
            source = root / "input.parquet"
            output = root / "out"
            registry.write_text(
                json.dumps(
                    [
                        {
                            "domain": "example.org",
                            "status": "verified_english",
                            "language": "en",
                            "feeds": [{"url": "https://example.org/feed/"}],
                        }
                    ]
                )
            )
            pl.DataFrame(
                {
                    "source": ["example.org"],
                    "normalized_url": ["https://example.org/article/"],
                    "article_key": ["existing-key"],
                    "link": ["https://example.org/article/"],
                    "title": ["An update from the local authority"],
                    "description": [
                        "Local officials have provided additional information for residents."
                    ],
                    "content": [""],
                    "prefilter_keep": [False],
                }
            ).write_parquet(source)
            before = source.read_bytes()
            argv = ["audit", "--input", str(source), "--output", str(output)]
            with (
                patch.object(module, "REGISTRY", registry),
                patch.object(sys, "argv", argv),
                patch.object(module, "fetch", return_value={"status": "ok", "data": xml}) as fetch,
            ):
                module.main()
            fetch.assert_called_once_with("https://example.org/feed/")
            result = pl.read_parquet(output / "rss_enriched_fixed_population.parquet")
            self.assertEqual(result["article_key"][0], "existing-key")
            self.assertEqual(result["categories"].to_list(), [["Road accidents"]])
            self.assertTrue(result["rss_after_keep"][0])
            feed = json.loads(next((output / "feeds").glob("*.json")).read_text())
            self.assertEqual(feed["entries"][0]["published_at"], "2026-11-29T07:00:00+00:00")
            with (
                patch.object(module, "REGISTRY", registry),
                patch.object(sys, "argv", argv + ["--offline"]),
                patch.object(module, "fetch", side_effect=AssertionError("Network disabled")),
            ):
                module.main()
            summary = json.loads((output / "summary.json").read_text())
            self.assertEqual(summary["feed_requests"], 0)
            self.assertEqual(summary["article_page_requests"], 0)
            self.assertEqual(source.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
