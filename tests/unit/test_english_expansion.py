import unittest

from scripts.maintenance.expand_english_corpus import (
    normalize_url,
    plausible_article,
    xml_records,
    parse_time,
    publication_time,
)
from bs4 import BeautifulSoup
import gzip


class ExpansionTests(unittest.TestCase):
    def test_timezone_offsets_are_preserved(self):
        self.assertEqual(
            parse_time("2026-11-28T03:00:00-05:00").isoformat(), "2026-11-28T08:00:00+00:00"
        )
        self.assertIsNone(parse_time(None))

    def test_tracking_removed_but_article_query_retained(self):
        self.assertEqual(
            normalize_url("https://example.org/story?id=42&utm_source=x#foo"),
            "https://example.org/story?id=42",
        )
        self.assertIsNone(normalize_url("http://example.org:bad/"))

    def test_article_urls_not_category_or_assets(self):
        self.assertTrue(
            plausible_article("https://example.org/news/two-vehicles-crash-on-main-road")
        )
        self.assertFalse(
            plausible_article("https://example.org/category/latest-news-from-the-town")
        )
        self.assertFalse(plausible_article("https://example.org/a-long-photo-file-from-crash.jpg"))

    def test_xml_sitemap_and_compression(self):
        body = b'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://example.org/a</loc><lastmod>2026-11-28</lastmod></url></urlset>'
        kind, rows = xml_records(gzip.compress(body))
        self.assertEqual(kind, "urlset")
        self.assertEqual(rows[0]["lastmod"], "2026-11-28")

    def test_actual_publication_date_not_sitemap_modified(self):
        html = '<meta property="article:published_time" content="2026-11-28T03:00:00-05:00">'
        self.assertEqual(
            publication_time(BeautifulSoup(html, "html.parser")), "2026-11-28T08:00:00+00:00"
        )
