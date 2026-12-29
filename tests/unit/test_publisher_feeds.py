import unittest
from unittest.mock import patch
from types import SimpleNamespace

from news_platform.config.crawlers import PUBLISHER_REGISTRY, RSS_SOURCES
from news_platform.config.schemas import RssBronzeBaseModel
from news_platform.ingestion.rss_crawler import crawl_rss
from news_platform.classification.body_fetch import valid_article_url
from news_platform.streaming.message import normalize_article


class PublisherFeedsTests(unittest.TestCase):
    def test_registry_covers_exact_requested_domains(self):
        from pathlib import Path

        domains = Path("docs/vietnam_publisher_domains_72.txt").read_text().splitlines()
        self.assertEqual(len(PUBLISHER_REGISTRY), 72)
        self.assertEqual(set(domains), {r["domain"] for r in PUBLISHER_REGISTRY})
        for r in PUBLISHER_REGISTRY:
            if r["status"] == "active":
                self.assertTrue(r["feeds"])
                self.assertIn(r["source"], RSS_SOURCES)

    def test_new_source_identity_and_host_isolation(self):
        row = normalize_article(
            dict(
                source="baolaocai_vn",
                title="Tai nạn ở Lào Cai",
                description="",
                pub_date="2026-11-28T08:00:00+07:00",
                link="https://baolaocai.vn/tin.html",
            )
        )
        self.assertTrue(row["article_key"])
        self.assertTrue(valid_article_url(row["link"], row["source"]))
        self.assertFalse(valid_article_url("https://example.org/tin.html", row["source"]))

    def test_atom_updated_summary_and_content_survive(self):
        xml = b"""<feed xmlns="http://www.w3.org/2005/Atom"><title>News</title><entry>
        <title>Road crash</title><link href="https://baolaocai.vn/test"/>
        <updated>2026-11-28T00:00:00Z</updated><summary>Lead</summary>
        <content type="html">Body evidence</content></entry></feed>"""
        response = SimpleNamespace(content=xml, raise_for_status=lambda: None)
        with patch("news_platform.ingestion.rss_crawler.requests.get", return_value=response):
            f = crawl_rss(
                "https://baolaocai.vn/feed",
                ["title", "description", "link"],
                ["title", "description", "pubDate", "link"],
                RssBronzeBaseModel,
            )
        self.assertEqual(f["description"][0], "Lead")
        self.assertEqual(f["content"][0], "Body evidence")
        self.assertIn("2026-11-28", f["pub_date"][0])

    def test_html_is_not_a_feed(self):
        response = SimpleNamespace(content=b"<html>Not RSS</html>", raise_for_status=lambda: None)
        with patch("news_platform.ingestion.rss_crawler.requests.get", return_value=response):
            with self.assertRaises(ValueError):
                crawl_rss("https://example.org", [], [], RssBronzeBaseModel)

    def test_vietnamese_day_first_feed_date(self):
        from news_platform.preprocessing.rss_generic import parse_rss_date

        date = parse_rss_date("28/11/2026 07:46:59")
        self.assertEqual(date.isoformat(), "2026-11-28T00:46:59+00:00")
