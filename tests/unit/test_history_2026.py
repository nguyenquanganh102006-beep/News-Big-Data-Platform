import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import scripts.maintenance.crawl_history_2026 as history
from news_platform.config.article_sources import source_language
from news_platform.streaming.message import normalize_article
from news_platform.preprocessing.history_urls import invalid_history_url
from news_platform.common.config import atomic_json as save_json


class HistoryTests(unittest.TestCase):
    def test_inventory_without_dashboard_catalog_preserves_crawler_checkpoint(self):
        import scripts.maintenance.history_inventory as inventory
        import polars as pl

        with TemporaryDirectory() as directory:
            root = Path(directory)
            bronze = root / "data/bronze/history_2026/example.com"
            bronze.mkdir(parents=True)
            archive = root / "data_artifacts"
            home = archive / "history_500k"
            home.mkdir(parents=True)
            progress = home / "progress.json"
            progress.write_text('{"saved":42}')
            save_json(
                archive / "dashboard_current.json", {"path": "snapshots/a2", "serving": "merged"}
            )
            pl.DataFrame({"title": ["A"], "link": ["https://example.com/article"]}).write_parquet(
                bronze / "old.parquet"
            )
            pl.DataFrame({"title": ["B"], "link": ["https://example.com/new"]}).write_parquet(
                bronze / "backfill500k_X.parquet"
            )
            with patch.multiple(inventory, ROOT=root, HOME=home, BRONZE=root / "data/bronze"):
                inventory.inventory()
            self.assertEqual(
                (home / "existing_articles.bin").read_bytes(),
                inventory.key("https://example.com/article"),
            )
            self.assertEqual(progress.read_text(), '{"saved":42}')

    def test_resource_and_cross_publisher_boundaries(self):
        self.assertEqual(
            invalid_history_url("https://example.com/photo.jpg", "example.com"),
            "non_article_resource",
        )
        self.assertEqual(
            invalid_history_url("https://example.com/photo.jfif", "example.com"),
            "non_article_resource",
        )
        self.assertEqual(
            invalid_history_url("https://example.com/photo.jpg.avif", "example.com"),
            "non_article_resource",
        )
        self.assertEqual(
            invalid_history_url("https://cdn.example.com/image?id=42", "example.com"),
            "cross_publisher_resource",
        )
        self.assertIsNone(
            invalid_history_url("https://www.example.com/news/story?id=42", "example.com")
        )
        self.assertIsNone(invalid_history_url("https://example.com/news/report.cms", "example.com"))

    def test_checkpoint_retries_transient_windows_lock(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "checkpoint.json"
            path.write_text('{"old":true}')
            original = Path.replace
            calls = []

            def locked_once(temporary, target):
                calls.append(1)
                if len(calls) == 1:
                    raise PermissionError("temporary Windows sharing violation")
                return original(temporary, target)

            with (
                patch.object(Path, "replace", locked_once),
                patch("news_platform.common.config.time.sleep"),
            ):
                save_json(path, {"new": True})
            self.assertEqual(json.loads(path.read_text()), {"new": True})
            self.assertEqual(len(calls), 2)

    def test_nested_news_metadata_not_lastmod(self):
        xml = b"""<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:n="http://www.google.com/schemas/sitemap-news/0.9"><url><loc>https://example.com/story</loc><lastmod>2026-11-29</lastmod><n:news><n:publication_date>2026-02-03T10:00:00Z</n:publication_date><n:title>Crash report</n:title></n:news></url></urlset>"""
        kind, row = next(history.sitemap(xml))
        self.assertEqual(kind, "urlset")
        self.assertEqual(row["publication_date"], "2026-02-03T10:00:00Z")
        self.assertNotEqual(row["publication_date"], row["lastmod"])

    def test_image_location_and_title_never_replace_article(self):
        xml = b"""<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9" xmlns:n="http://www.google.com/schemas/sitemap-news/0.9" xmlns:i="http://www.google.com/schemas/sitemap-image/1.1"><url><loc>https://example.com/real-story</loc><n:news><n:publication_date>2026-02-03T10:00:00Z</n:publication_date><n:title>Road crash report</n:title></n:news><i:image><i:loc>https://img.example.com/photo.jpg</i:loc><i:title>Photo credit</i:title></i:image></url></urlset>"""
        _, row = next(history.sitemap(xml))
        self.assertEqual(row["loc"], "https://example.com/real-story")
        self.assertEqual(row["title"], "Road crash report")

    def test_no_invented_year(self):
        self.assertFalse(history.year2026(None))
        self.assertFalse(history.year2026("2025-11-28T10:00:00Z"))
        self.assertFalse(history.year2026("2027-01-01T10:00:00Z"))
        self.assertTrue(history.year2026("2026-01-01T10:00:00Z"))

    def test_english_source_language_is_trusted(self):
        domain = next(r["domain"] for r in history.sources() if r["language"] == "en")
        row = normalize_article(
            dict(
                source=domain,
                title="Road crash",
                description="",
                link="https://" + domain + "/road-crash",
                pub_date="2026-01-01T10:00:00Z",
                language="vi",
            )
        )
        self.assertEqual(row["language"], "en")
        self.assertEqual(source_language(domain), "en")

    def test_export_resume_is_idempotent(self):
        with TemporaryDirectory() as directory:
            db = sqlite3.connect(":memory:")
            db.execute("CREATE TABLE articles(url TEXT PRIMARY KEY,payload TEXT)")
            db.execute(
                "INSERT INTO articles VALUES (?,?)",
                (
                    "https://example.com/1",
                    json.dumps({"title": "One", "link": "https://example.com/1"}),
                ),
            )
            history.export(db, Path(directory))
            history.export(db, Path(directory))
            self.assertEqual(len(list(Path(directory).glob("*.orc"))), 1)
            self.assertEqual(
                json.loads((Path(directory) / "export_checkpoint.json").read_text())["rowid"], 1
            )
            db.close()

    def test_old_resource_rows_preserved_but_not_exported(self):
        with TemporaryDirectory() as directory:
            folder = Path(directory)
            db = sqlite3.connect(folder / "frontier.sqlite")
            db.executescript(
                "CREATE TABLE articles(url TEXT PRIMARY KEY,payload TEXT); CREATE TABLE frontier(url TEXT PRIMARY KEY,kind TEXT,status TEXT,error TEXT);"
            )
            db.executemany(
                "INSERT INTO articles VALUES (?,?)",
                [
                    (
                        "https://example.com/story",
                        json.dumps({"title": "News", "link": "https://example.com/story"}),
                    ),
                    (
                        "https://cdn.example.com/photo.jpg",
                        json.dumps({"title": "Photo", "link": "https://cdn.example.com/photo.jpg"}),
                    ),
                ],
            )
            db.execute(
                "INSERT INTO frontier VALUES ('https://example.com/news.xml','map','ok',NULL)"
            )
            db.commit()
            db.close()
            db = history.open_frontier(folder, "example.com")
            self.assertEqual(db.execute("SELECT count(*) FROM articles").fetchone()[0], 2)
            self.assertEqual(
                db.execute("SELECT count(*) FROM articles WHERE valid_article=1").fetchone()[0], 1
            )
            self.assertEqual(db.execute("SELECT count(*) FROM invalid_articles").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT status FROM frontier").fetchone()[0], "pending")
            out = folder / "bronze"
            out.mkdir()
            history.export(db, out)
            from news_platform.common.local_orc import read_frame

            self.assertEqual(read_frame(next(out.rglob("*.orc"))).height, 1)
            db.close()


if __name__ == "__main__":
    unittest.main()
