from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import MagicMock

from pymongo.errors import ServerSelectionTimeoutError

from news_platform.analytics.api import MongoAnalytics, crawl_inventory, dashboard_params


class MongoAnalyticsTests(TestCase):
    def test_live_crawl_inventory_uses_bronze_partitions(self):
        medallion = SimpleNamespace(
            manifests=lambda layer: [
                ("bronze/2026-01-01/a.manifest.json", {"rows": 3}),
                ("bronze/2026-01-01/b.manifest.json", {"rows": 2}),
                ("bronze/2026-01-02/c.manifest.json", {"rows": 1}),
            ]
        )
        result = crawl_inventory(medallion)
        self.assertEqual(
            result["result"],
            [
                {"partition": "2026-01-01", "captures": 5},
                {"partition": "2026-01-02", "captures": 1},
            ],
        )
        self.assertIsNone(result["revision"])

    def test_one_snapshot_for_head_watermark_and_all_nested_queries(self):
        db = MagicMock()
        db.head.find_one.return_value = {"revision": 17}
        db.revisions.find_one.return_value = {
            "committed_at": datetime(2026, 1, 1, tzinfo=timezone.utc)
        }
        engine = MongoAnalytics(db)
        with engine.pin() as first:
            db.head.find_one.return_value = {"revision": 18}
            with engine.pin() as nested:
                self.assertIs(first, nested)
                self.assertEqual(nested.revision, 17)
                self.assertEqual(engine.get_watermark(), first.watermark)
                engine.execute_query("Qgeo")
                engine.read_table("events")
                session = engine.session
        db.client.start_session.assert_called_once_with(snapshot=True)
        db.head.find_one.assert_called_once_with({"_id": "gold"}, {"revision": 1}, session=session)
        db.revisions.find_one.assert_called_once_with(
            {"_id": 17}, {"committed_at": 1}, session=session
        )
        events = db["events"]
        self.assertIs(events.aggregate.call_args.kwargs["session"], session)
        self.assertIs(events.find.call_args.kwargs["session"], session)
        with engine.pin() as second:
            self.assertEqual(second.revision, 18)

    def test_unavailable_mongo_never_reuses_last_success(self):
        db = MagicMock()
        db.head.find_one.return_value = {"revision": 0}
        engine = MongoAnalytics(db)
        with engine.pin() as empty:
            self.assertEqual(empty.revision, 0)
        db.head.find_one.side_effect = ServerSelectionTimeoutError("offline")
        with self.assertRaises(ServerSelectionTimeoutError):
            engine.get_watermark()

    def test_missing_revision_is_not_an_empty_snapshot(self):
        db = MagicMock()
        db.head.find_one.return_value = {"revision": 5}
        db.revisions.find_one.return_value = None
        with self.assertRaises(RuntimeError):
            MongoAnalytics(db).get_watermark()

    def test_dashboard_parameters(self):
        self.assertEqual(
            dashboard_params("limit=10&offset=20&fold=false&vehicle=car"),
            dict(limit=10, offset=20, fold=False, vehicle="car"),
        )
        for query in ("limit=5&limit=10", "fold=1", "offset=bad"):
            with self.subTest(query=query), self.assertRaises(ValueError):
                dashboard_params(query)
