from datetime import datetime, timedelta, timezone
from unittest import TestCase
from unittest.mock import MagicMock

from news_platform.analytics.api import LiveAnalytics, MongoAnalytics, dashboard_event_fields
from tests.integration.test_capabilities import requires_mongo, seeded


class MergedAnalyticsTests(TestCase):
    def test_publish_excludes_copied_and_mixed_events(self):
        from scripts.simulation.sim_publish import groups

        url = "https://simulation.invalid/phase7-v1/" + "a" * 64 + "/01"
        articles = [{"_id": k, "url": url if k != "c" else "https://example.com"} for k in "abcd"]
        events = [
            dict(_id="one", article_count=1, anchor_article_key="a"),
            dict(_id="mixed", article_count=2, anchor_article_key="b"),
        ]
        links = [dict(_id=k, event_id="one" if k == "a" else "mixed") for k in "abc"]
        result = groups(events, links, articles, [{"_id": "d"}])
        self.assertEqual([row["_id"] for row in result["articles"]], ["a", "d"])
        self.assertEqual(result["events"], events[:1])
        self.assertEqual(result["links"], links[:1])
        with self.assertRaises(RuntimeError):
            groups(events, links[:2], articles, [])

    def test_publication_is_required_and_revisions_are_distinct(self):
        db = MagicMock()
        now = datetime.now(timezone.utc)
        db.revisions.find_one.return_value = {"committed_at": now}
        heads = {"gold": {"revision": 3}}
        db.head.find_one.side_effect = lambda match, *args, **kwargs: heads.get(match["_id"])
        engine = MongoAnalytics(db, merged=True)
        with self.assertRaises(RuntimeError):
            engine.get_watermark()
        for sim, live in [(1, 3), (1, 4), (2, 4)]:
            heads.update(gold={"revision": live}, merged={"revision": sim, "committed_at": now})
            with engine.pin() as snapshot:
                self.assertEqual(snapshot.revision, (sim << 32) + live)
                with engine.pin() as nested:
                    self.assertIs(snapshot, nested)

    @requires_mongo
    def test_live_and_merged_share_silver_but_not_gold(self):
        now = datetime.now(timezone.utc)
        with seeded(
            {
                "catalog": [
                    {"article_key": "a", "accident_label": "accident", "is_duplicate": False}
                ]
            },
            now,
        ) as live:
            db = live.db
            for table in ("events", "articles", "links", "reviews"):
                if table not in db.list_collection_names():
                    db.create_collection(table)
                simulated = "canonical_sim_" + table
                db.create_collection(simulated)
                db.create_collection(
                    "merged_" + table, viewOn=table, pipeline=[{"$unionWith": simulated}]
                )
            for prefix, key in [("", "a"), ("canonical_sim_", "b")]:
                db[prefix + "events"].insert_one(
                    dict(
                        _id=key,
                        event_id=key,
                        first_published_at=now - timedelta(days=1),
                        article_count=1,
                        country="Vietnam",
                        province="Huế",
                        anchor_article_key=key,
                    )
                )
                db[prefix + "links"].insert_one(dict(_id=key, article_key=key, event_id=key))
                db[prefix + "articles"].insert_one(
                    dict(
                        _id=key,
                        source=key,
                        title=key,
                        extraction_payload={},
                        article_key=key,
                        url="https://example.org/" + key,
                        published_at=now,
                    )
                )
            db.head.insert_one(dict(_id="merged", revision=1, committed_at=now))
            for engine, n in [(live, 1), (MongoAnalytics(db, merged=True), 2)]:
                with engine.pin() as snap:
                    svc = LiveAnalytics(engine, snap)
                    self.assertEqual(engine.read_table("events").height, n)
                    stats = svc.get("/analytics/pipeline")["result"]
                    self.assertEqual((stats["silver"], stats["events"], stats["linked"]), (1, n, n))
                    rows = svc.get("/events/search", source="b")["result"]
                    self.assertEqual(len(rows), n - 1)
                    if rows:
                        dashboard_event_fields(engine, rows)
                        self.assertEqual(rows[0]["article_url"], "https://example.org/b")
                        self.assertEqual(rows[0]["province"], "Huế")
                        self.assertEqual(
                            svc.get("/events/b")["result"]["members"][0]["article_key"], "b"
                        )
