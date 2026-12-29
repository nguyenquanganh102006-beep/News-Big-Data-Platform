from pathlib import Path
import unittest
from unittest.mock import patch
from tempfile import TemporaryDirectory
import json

import scripts.maintenance.crawl_english_sources as collector


class EnglishCollectorTests(unittest.TestCase):
    def test_comment_feeds_and_entries_are_not_articles(self):
        self.assertTrue(collector.is_comment_feed("https://example.org/comments/feed/"))
        self.assertTrue(collector.is_comment_feed("https://example.org/?feed=comments-rss2"))
        self.assertFalse(collector.is_comment_feed("https://example.org/news/feed/"))
        self.assertTrue(
            collector.is_comment_entry(
                {"title": "Comment on Crash by Jane", "link": "https://example.org/story/"}
            )
        )
        self.assertTrue(
            collector.is_comment_entry(
                {"title": "Thanks", "link": "https://example.org/story/#comment-12"}
            )
        )
        self.assertFalse(
            collector.is_comment_entry(
                {"title": "Minister comments on road safety", "link": "https://example.org/story/"}
            )
        )
        xml = b"""<rss version="2.0"><channel><title>Comments</title><item><title>Comment on Crash by Jane</title>
        <link>https://example.org/story/#comment-12</link><pubDate>Sat, 28 Nov 2026 07:00:00 GMT</pubDate>
        </item></channel></rss>"""
        self.assertIsNone(collector.parse_feed(xml, "example.org"))

    def test_polling_uses_configured_language_without_detection(self):
        import polars as pl

        xml = b"""<rss version="2.0"><channel><title>News</title><item><title>Crash</title>
        <link>https://example.org/story</link><pubDate>Sat, 28 Nov 2026 07:00:00 GMT</pubDate>
        <category>Road accidents</category>
        </item></channel></rss>"""
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            registry = root / "registry.json"
            registry.write_text(
                json.dumps(
                    [
                        {
                            "domain": "example.org",
                            "status": "verified_english",
                            "language": "en",
                            "feeds": [{"url": "https://example.org/rss"}],
                        }
                    ]
                )
            )
            with (
                patch.object(collector, "REGISTRY", registry),
                patch.object(collector, "BRONZE", root / "bronze"),
                patch.object(collector, "ARTIFACTS", root / "artifacts"),
                patch.object(collector, "fetch", return_value={"status": "ok", "data": xml}),
                patch.object(
                    collector, "english_feed", side_effect=AssertionError("Unexpected detection")
                ),
            ):
                collector.collect_rss()
            files = list((root / "bronze").rglob("*.parquet"))
            self.assertEqual(len(files), 1)
            self.assertEqual(pl.read_parquet(files[0])["language"].to_list(), ["en"])
            self.assertEqual(
                pl.read_parquet(files[0])["categories"].to_list(), [["Road accidents"]]
            )

    def test_seed_urls_are_unique_and_not_vietnamese_sources(self):
        urls = collector.SEEDS.read_text().splitlines()
        self.assertEqual(len(urls), 393)
        self.assertEqual(len(set(urls)), 393)
        self.assertTrue(all(collector.safe_url(u) for u in urls))
        self.assertEqual(collector.BRONZE.parts[-2:], ("bronze", "english"))

    def test_private_and_credential_urls_are_rejected(self):
        for u in [
            "http://localhost/a",
            "http://127.0.0.1/a",
            "http://192.168.1.1/feed",
            "https://user:pass@example.org",
            "file:///etc/passwd",
            "http://example.org:81",
        ]:
            self.assertFalse(collector.safe_url(u), u)

    def test_feed_requires_dated_publisher_articles(self):
        xml = b"""<rss version="2.0"><channel><title>News</title><item><title>Crash</title>
        <link>https://example.org/story</link><pubDate>Sat, 28 Nov 2026 07:00:00 GMT</pubDate>
        </item></channel></rss>"""
        self.assertIsNotNone(collector.parse_feed(xml, "example.org"))
        self.assertIsNone(collector.parse_feed(xml, "other.org"))
        self.assertIsNone(
            collector.parse_feed(
                xml.replace(b"<pubDate>", b"<x>").replace(b"</pubDate>", b"</x>"), "example.org"
            )
        )
        self.assertIsNone(collector.parse_feed(b"<html>not RSS</html>", "example.org"))

    def test_jsonld_and_article_containers_only(self):
        body = "Evidence of the road crash and responding emergency crews. " * 10
        text, method = collector.extract_body(
            "<article><p>" + body + "</p><aside>Related</aside></article>"
        )
        self.assertEqual(method, "article_container")
        self.assertIn("Evidence", text)
        self.assertEqual(
            collector.extract_body("<body><nav>" + body + "</nav></body>"), (None, None)
        )

    def test_feed_autodiscovery_can_use_offsite_official_feed(self):
        html = '<link rel="alternate" type="application/rss+xml" href="https://rss.example.org/local.xml">'
        self.assertEqual(
            collector.feed_candidates(html, "https://example.org"),
            ["https://rss.example.org/local.xml"],
        )

    def test_offsite_redirect_retains_evidence_but_is_not_success(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            seeds = root / "seeds.txt"
            seeds.write_text("https://example.org/story\n")
            html = (
                "<article><p>" + "Crash evidence and emergency response. " * 12 + "</p></article>"
            ).encode()
            response = {
                "url": "https://example.org/story",
                "final_url": "https://other.org/story",
                "status": "ok",
                "data": html,
            }
            with (
                patch.object(collector, "SEEDS", seeds),
                patch.object(collector, "BRONZE", root / "bronze"),
                patch.object(collector, "ARTIFACTS", root / "artifacts"),
                patch.object(collector, "fetch", return_value=response),
            ):
                collector.collect_seeds()
            summary = json.loads((root / "artifacts/seed_summary.json").read_text())
            self.assertEqual(summary["statuses"], {"redirect_review": 1})

    def test_language_tag_does_not_override_non_english_feed_text(self):
        from types import SimpleNamespace

        f = SimpleNamespace(feed={"language": "en"})
        hindi = {"title": "सड़क दुर्घटना में पुलिस ने घायलों को अस्पताल पहुंचाया। " * 12}
        self.assertFalse(collector.english_feed(f, [hindi])[0])
        english = {
            "title": "Police responded to a road crash involving two vehicles. Emergency crews took injured passengers to hospital. "
            * 8
        }
        self.assertTrue(collector.english_feed(f, [english])[0])
