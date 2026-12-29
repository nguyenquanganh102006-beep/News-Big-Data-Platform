"""Offline checks for supplemental Bronze collection."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import polars as pl

from scripts.maintenance import crawl_history_500k as crawler


class SupplementTests(unittest.TestCase):
    def test_sitemap_ampersand_preserves_link_not_lastmod(self):
        raw = b"<urlset><url><loc>https://example.org/article?a=5&b=7&amp;c=1</loc><lastmod>2026-01-01</lastmod></url></urlset>"
        [(kind, entry)] = crawler.archive_sitemap(raw)
        self.assertEqual(kind, "urlset")
        self.assertEqual(entry["loc"], "https://example.org/article?a=5&b=7&c=1")
        self.assertNotIn("publication_date", entry)

    def test_wordpress_year(self):
        records = [
            dict(
                link="https://example.org/article",
                title={"rendered": "News &amp; traffic"},
                date_gmt=f"{year}-01-10T00:00:00",
            )
            for year in (2025, 2026, 2027)
        ]
        with patch.object(crawler, "year_of", side_effect=lambda v: int(v[:4])):
            [(status, rows)] = crawler.wordpress_posts(
                lambda _: ("ok", json.dumps(records)), "https://example.org", 2026
            )
        self.assertEqual(status, "wp_ok")
        self.assertEqual([r["pub_date"] for r in rows], ["2026-01-10T00:00:00Z"])

    def test_index_rejects_incomplete_history(self):
        with (
            TemporaryDirectory() as temp,
            patch.object(crawler, "OLD", Path(temp) / "history_2026"),
        ):
            folder = Path(temp) / "phase7/historical_backfill"
            (folder / "input").mkdir(parents=True)
            (folder / "inventory.json").write_text('{"unique_articles":1}')
            with self.assertRaises(ValueError):
                crawler.supplement_index()
            pl.DataFrame({"link": ["https://example.org/item?utm_source=x"]}).write_parquet(
                folder / "input/test.parquet"
            )
            self.assertIn(crawler.key("https://example.org/item"), crawler.supplement_index())
