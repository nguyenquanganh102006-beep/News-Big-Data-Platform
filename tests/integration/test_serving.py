from contextlib import contextmanager
from datetime import datetime, timezone
import json
import unittest
from urllib.parse import urlencode

from news_platform.serving.api import response


class Page:
    def __init__(self, rows):
        self.rows = rows

    def sort(self, field, direction):
        assert (field, direction) == ("_id", 1)
        self.rows.sort(key=lambda row: row["_id"])
        return self

    def limit(self, count):
        return self.rows[:count]


class Collection:
    def __init__(self, db, *rows):
        self.db, self.rows = db, rows

    def find(self, query, fields, *, session):
        assert session is not None and session is self.db.active
        assert not {"input_payload", "raw_observation", "credentials"} & fields.keys()

        def matches(row):
            for key, value in query.items():
                if isinstance(value, dict):
                    if row[key] <= value["$gt"]:
                        return False
                elif row[key] != value:
                    return False
            return True

        return Page([row for row in self.rows if matches(row)])

    def find_one(self, *args, **kwargs):
        return next(iter(self.find(*args, **kwargs).rows), None)


class Database:
    def __init__(self):
        self.client = self
        self.active = None
        self.head = Collection(self, dict(_id="gold", revision=12))
        self.events = Collection(
            self,
            dict(
                _id="event-1", article_count=2, total_injuries=None, vehicles_involved='["xe máy"]'
            ),
        )
        self.links = Collection(
            self,
            dict(_id="b", event_id="event-1"),
            dict(_id="z", event_id="other"),
            dict(_id="a", event_id="event-1"),
        )
        self.reviews = Collection(
            self,
            dict(_id="c", status="pending", reasons='["missing_city"]'),
            dict(_id="d", status="pending"),
            dict(_id="e", status="resolved"),
        )
        self.articles = Collection(
            self,
            dict(
                _id="a",
                title="Hà Nội",
                revision=6,
                credentials="hidden",
                url="https://user:hidden@news.invalid/a?token=hidden#x",
                published_at=datetime(2026, 12, 1, tzinfo=timezone.utc),
            ),
        )
        self.catalog = Collection(
            self,
            dict(
                _id="a",
                raw_observation="hidden",
                bronze_reference="bronze/2026-12-01/a.manifest.json#0",
                silver_manifest="silver/stream/2026-12-01/00/b.manifest.json",
                feature_manifest="https://user:hidden@example.invalid",
            ),
            dict(_id="c", accident_label="accident"),
            dict(_id="news"),
        )

    @contextmanager
    def start_session(self, *, snapshot):
        assert snapshot and self.active is None
        self.active = object()
        try:
            yield self.active
        finally:
            self.active = None


class ServingTest(unittest.TestCase):
    def setUp(self):
        self.db = Database()

    def request(self, path, status=200):
        code, body = response(self.db, path)
        self.assertEqual(code, status, body)
        self.assertNotIn(b"hidden", body)
        self.assertIsNone(self.db.active)
        return json.loads(body)

    def test_health_and_snapshot(self):
        self.assertEqual(self.request("/health"), {"status": "ready", "revision": 12})
        self.assertEqual(self.request("/revision"), {"revision": 12})
        self.db.head = Collection(self.db)
        self.request("/health", 503)

    def test_article_review_and_provenance(self):
        result = self.request("/articles/a")
        self.assertEqual(result["article"]["url"], "https://news.invalid/a")
        self.assertEqual(result["article"]["published_at"], "2026-12-01T00:00:00+00:00")
        self.assertEqual(result["membership"]["event_id"], "event-1")
        self.assertIsNone(result["review"])
        self.assertEqual(self.request("/articles/c")["review"]["reasons"], ["missing_city"])
        self.assertIsNone(self.request("/articles/news")["article"])
        provenance = self.request("/articles/a/provenance")["provenance"]
        self.assertEqual(provenance["bronze_reference"], "bronze/2026-12-01/a.manifest.json#0")
        self.assertIsNone(provenance["feature_manifest"])

    def test_event_members_and_stale_revision(self):
        event = self.request("/events/event-1")["event"]
        self.assertEqual(event["vehicles_involved"], ["xe máy"])
        self.assertIsNone(event["total_injuries"])
        path = "/events/event-1/members?"
        page = self.request(path + "limit=1&revision=12")
        self.assertEqual(page["items"][0]["article_key"], "a")
        query = urlencode({"cursor": page["next_cursor"]})
        last = self.request(path + query)
        self.assertEqual(last["items"][0]["article_key"], "b")
        self.assertIsNone(last["next_cursor"])
        self.request("/reviews?" + query, 400)
        self.db.head.rows[0]["revision"] = 13
        self.assertEqual(self.request(path + query, 409)["revision"], 13)
        self.request("/events/event-1?revision=12", 409)

    def test_review_pagination_keeps_status(self):
        first = self.request("/reviews?limit=1")
        self.assertEqual(first["items"][0]["article_key"], "c")
        query = urlencode({"cursor": first["next_cursor"]})
        self.assertEqual(self.request("/reviews?" + query)["items"][0]["article_key"], "d")
        self.request("/reviews?status=resolved&" + query, 400)
        self.assertEqual(self.request("/reviews?status=resolved")["items"][0]["article_key"], "e")

    def test_invalid_requests_and_missing_detail(self):
        for query in (
            "cursor=##",
            "cursor=A",
            "limit=0",
            "limit=101",
            "limit=1&limit=2",
            "status=all",
            "status[$ne]=resolved",
            "revision=-1",
        ):
            self.request("/reviews?" + query, 400)
        for path in (
            "/events/missing",
            "/articles/missing",
            "/articles/missing/provenance",
            "/articles/..%2Ffoo",
            "/events/missing/members",
            "/analytics/Q1",
        ):
            self.request(path, 404)

    def test_driver_exception_is_private(self):
        class Failed:
            def start_session(self, *, snapshot):
                raise RuntimeError("mongodb://hidden")

        self.db.client = Failed()
        self.request("/revision", 503)
