import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

from news_platform.ingestion.article_body import parse_body, same_article

import scripts.maintenance.crawl_accident_bodies as collector
import scripts.maintenance.publish_accident_bodies as publisher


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
            rows = [
                dict(
                    _id=key,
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
            gold = MagicMock()
            gold.name = "test"
            gold.head.find_one.return_value = {"revision": 22}
            gold.reviews.find.return_value = [{"_id": "a"}]

            def find(query, projection, session):
                self.assertEqual(query, {"accident_label": "accident", "is_duplicate": False})
                return [r for r in rows if all(r[k] == v for k, v in query.items())]

            gold.catalog.find.side_effect = find
            db = sqlite3.connect(home / "queue.sqlite")
            try:
                with (
                    patch.object(collector, "HOME", home),
                    patch.object(collector, "mongo", return_value=(MagicMock(), gold)),
                ):
                    first = collector.initialize(db)
                    self.assertEqual(first["revision"], 22)
                    self.assertEqual(
                        db.execute("SELECT article_key,priority FROM queue").fetchall(), [("a", 0)]
                    )
                    rows[0]["accident_label"] = "not_accident"
                    collector.initialize(db)
                    self.assertEqual(
                        db.execute("SELECT status FROM queue").fetchall(), [("out_of_scope",)]
                    )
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
        old = dict(
            source="vnexpress",
            article_key="photo",
            title="image",
            accident_label="accident",
            link="https://timesofindia.indiatimes.com/city/road-crash/photo/123.cms?imgsize=100",
        )
        records = [
            dict(
                article=old,
                result=dict(status="ok", content="new", checked_at="2026-01-02T00:00:00Z"),
            )
        ]
        db = MagicMock()
        db.catalog.find.return_value = []
        self.assertFalse(publisher.updates(records, db))
        self.assertEqual(db.catalog.find.call_args.args[0]["_id"], {"$in": []})

    def test_verified_body_updates_use_batch_and_resume_the_following_days(self):
        raw = dict(
            source="vnexpress",
            title="Title",
            content="",
            link="https://vnexpress.net/new-1.html",
            pub_date="2026-01-03T01:00:00+07:00",
            accident_label="accident",
            is_duplicate=False,
        )
        key = publisher.normalized_bronze(raw)["article_key"]
        old = dict(raw, article_key=key, _id=key)
        result = dict(status="ok", content="new", checked_at="2026-01-03T03:00:00Z")
        records = [dict(article=old, result=result)]
        store = MagicMock()
        store.db.name = "test"
        store.db.catalog.find.return_value = [old]
        storage = MagicMock()
        with TemporaryDirectory() as directory:
            progress = Path(directory) / "report.json"
            with patch.object(
                publisher,
                "backfill",
                side_effect=[[{"day": "2026-01-02", "revision": 5}], RuntimeError("interrupted")],
            ):
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    publisher.publish(records, store, storage, progress)
            query = store.db.catalog.find.call_args.args[0]
            self.assertEqual(
                query, {"accident_label": "accident", "is_duplicate": False, "_id": {"$in": [key]}}
            )
            layer, day, observation, rows = storage.publish.call_args.args
            self.assertEqual((layer, day), ("bronze", "2026-01-02"))
            self.assertTrue(observation.startswith("history-v4/"))
            self.assertEqual(rows[0]["content"], "new")
            self.assertEqual(
                json.loads(progress.read_bytes())["pending_days"],
                ["2026-01-03", "2026-01-04", "2026-01-05"],
            )
            store.db.catalog.find.return_value = []
            with patch.object(publisher, "backfill", return_value=[]) as batch:
                publisher.publish(records, store, storage, progress)
                self.assertEqual(batch.call_count, 3)
                self.assertEqual(storage.publish.call_count, 1)
            outcome = json.loads(progress.read_bytes())
            self.assertEqual(outcome["pending_days"], [])
            self.assertEqual(outcome["updated_articles"], 1)
            self.assertEqual(outcome["receipts"], [{"day": "2026-01-02", "revision": 5}])


if __name__ == "__main__":
    unittest.main()
