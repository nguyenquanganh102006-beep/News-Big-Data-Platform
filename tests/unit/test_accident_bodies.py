import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb
import polars as pl
from news_platform.ingestion.article_body import parse_body, same_article

import scripts.maintenance.crawl_accident_bodies as collector


class BodyTests(unittest.TestCase):
    def test_jsonld_primary_article(self):
        body = "Two people were injured when their car hit a tree on the highway. Police in Ohio said the injured passengers were taken to the local hospital for treatment."
        html = (
            '<h1>Two injured in highway crash</h1><script type="application/ld+json">'
            + json.dumps(
                dict(
                    **{"@type": "NewsArticle"},
                    headline="Two injured in highway crash",
                    url="https://example.com/story",
                    articleBody=body,
                )
            )
            + "</script>"
        )
        result = parse_body(
            html,
            source="example",
            url="https://example.com/story",
            expected_title="Two injured in highway crash",
        )
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["content"], body)

    def test_other_story_json_and_related_sidebar_are_excluded(self):
        body = "A car hit a roadside tree in Ohio. Two people were injured and taken to a local hospital. Police are investigating the circumstances of this collision."
        other = "A completely different bus crash in London killed twenty passengers. " * 4
        html = (
            '<h1>Two injured in Ohio car crash</h1><script type="application/ld+json">'
            + json.dumps(dict(url="https://example.com/another", articleBody=other))
            + "</script><article><p>"
            + body
            + "</p><aside><p>"
            + other
            + "</p></aside></article>"
        )
        result = parse_body(
            html,
            source="example",
            url="https://example.com/story",
            expected_title="Two injured in Ohio car crash",
        )
        self.assertEqual(result["status"], "ok")
        self.assertIn("Ohio", result["content"])
        self.assertNotIn("London", result["content"])

    def test_different_headline_and_canonical_are_quarantined(self):
        result = parse_body(
            "<h1>Subscribe to our newspaper</h1>",
            source="example",
            url="https://example.com/story",
            expected_title="Two injured in highway crash",
        )
        self.assertEqual(result["status"], "headline_mismatch")
        result = parse_body(
            '<h1>Two injured in highway crash</h1><link rel="canonical" href="https://example.com/another">',
            source="example",
            url="https://example.com/story",
            expected_title="Two injured in highway crash",
        )
        self.assertEqual(result["status"], "canonical_mismatch")
        self.assertTrue(
            same_article(
                "https://www.example.com/story?utm_source=rss", "https://example.com/story"
            )
        )

    def test_same_slug_newsletter_alias_and_explicit_syndication(self):
        title = "Two people injured in highway collision"
        body = "Two people were injured in a collision on the highway near Lincoln. Police officers said they were taken to a local hospital and are investigating the crash."
        html = f'<h1>{title}</h1><link rel="canonical" href="https://example.com/news/local/two-people-injured-in-highway-collision"><article><p>{body}</p></article>'
        result = parse_body(
            html,
            source="example",
            url="https://example.com/newsletter/two-people-injured-in-highway-collision",
            expected_title=title,
        )
        self.assertEqual(result["status"], "ok")
        html = (
            f'<h1>{title}</h1><link rel="canonical" href="https://wire.example.org/primary-report"><script type="application/ld+json">'
            + json.dumps(
                dict(
                    headline=title, url="https://wire.example.org/primary-report", articleBody=body
                )
            )
            + "</script>"
        )
        result = parse_body(
            html, source="example", url="https://example.com/story", expected_title=title
        )
        self.assertEqual(result["status"], "ok")
        self.assertTrue(result["canonical_alias_verified"])

    def test_only_accident_nonduplicate_rows_enter_queue(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            home = root / "data_artifacts/accident_bodies"
            home.mkdir(parents=True)
            snapshot = root / "data_artifacts/dashboard_snapshots/test"
            (snapshot / "gold/batch").mkdir(parents=True)
            rows = [
                dict(
                    article_key=key,
                    source="example.com",
                    link=f"https://example.com/{key}",
                    title="Crash report",
                    accident_label=label,
                    is_duplicate=duplicate,
                    pub_date=None,
                    content="",
                )
                for key, label, duplicate in [
                    ("a", "accident", False),
                    ("b", "uncertain", False),
                    ("c", "not_accident", False),
                    ("d", "accident", True),
                ]
            ]
            pl.DataFrame(rows).write_parquet(snapshot / "articles.parquet")
            (root / "data_artifacts/dashboard_current.json").write_text(
                json.dumps(dict(path="dashboard_snapshots/test"))
            )
            with duckdb.connect(str(snapshot / "gold/batch/canonical.duckdb")) as gold:
                gold.execute(
                    "CREATE TABLE canonical_match_reviews(article_key VARCHAR,status VARCHAR)"
                )
            db = sqlite3.connect(home / "queue.sqlite")
            try:
                with patch.object(collector, "ROOT", root), patch.object(collector, "HOME", home):
                    collector.initialize(db)
                self.assertEqual(db.execute("SELECT article_key FROM queue").fetchall(), [("a",)])
            finally:
                db.close()

    def test_image_alias_requires_saved_same_publisher_article(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            folder = root / "data_artifacts/history_2026/timesofindia.indiatimes.com"
            folder.mkdir(parents=True)
            photo = "https://timesofindia.indiatimes.com/city/two-injured-in-car-crash/photo/123.cms?imgsize=100"
            canonical = "https://timesofindia.indiatimes.com/city/two-injured-in-car-crash/articleshow/123.cms"
            row = dict(link=photo, title="Two injured in car crash")
            with sqlite3.connect(folder / "frontier.sqlite") as db:
                db.execute("CREATE TABLE articles(url TEXT,payload TEXT,valid_article INTEGER)")
                db.execute(
                    "INSERT INTO articles VALUES (?,?,1)",
                    (canonical, json.dumps(dict(title=row["title"]))),
                )
            db.close()
            with patch.object(collector, "ROOT", root):
                self.assertEqual(collector.resolve_article_url(row), canonical)
            row["title"] = "Unrelated news about shopping and prices"
            with patch.object(collector, "ROOT", root):
                self.assertEqual(collector.resolve_article_url(row), photo)

    def test_video_description_never_becomes_a_full_body(self):
        html = (
            '<h1>Maryland highway worker hurt in car crash</h1><script type="application/ld+json">'
            + json.dumps(
                {
                    "@type": "VideoObject",
                    "name": "Maryland highway worker hurt in car crash",
                    "description": "A report about this incident.",
                }
            )
            + "</script>"
        )
        result = parse_body(
            html,
            source="example",
            url="https://example.com/video/story",
            expected_title="Maryland highway worker hurt in car crash",
        )
        self.assertEqual(result["status"], "video_without_body")
        self.assertFalse(result["content"])

    def test_publication_does_not_resurrect_old_photo_rows(self):
        from news_platform.dashboard.bilingual import missing_valid_history

        old = pl.DataFrame(
            [
                dict(
                    article_key="photo",
                    link="https://timesofindia.indiatimes.com/city/road-crash/photo/123.cms?imgsize=100",
                ),
                dict(article_key="valid", link="https://example.com/news/story"),
            ]
        )
        result = missing_valid_history(old, pl.Series("article_key", [], dtype=pl.String))
        self.assertEqual(result["article_key"].to_list(), ["valid"])
        self.assertTrue(
            missing_valid_history(old, pl.Series("article_key", ["photo", "valid"])).is_empty()
        )


if __name__ == "__main__":
    unittest.main()
