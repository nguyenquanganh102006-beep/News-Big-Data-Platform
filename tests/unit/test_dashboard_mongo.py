from unittest import TestCase
from unittest.mock import MagicMock, patch

from news_platform.dashboard import merged


class MongoDashboardTest(TestCase):
    def setUp(self):
        self.db = MagicMock()
        self.db.head.find.return_value = [{"_id": "gold", "revision": 7}]
        self.db.__getitem__.side_effect = lambda name: getattr(self.db, name)
        database = patch.object(merged, "database", return_value=self.db)
        database.start()
        self.addCleanup(database.stop)

    def test_canonical_available_before_first_merge(self):
        self.assertEqual(merged.revisions(), (7, 0))
        with self.assertRaisesRegex(RuntimeError, "not been published"):
            merged.snapshot.__wrapped__((7, 0), "Merged")
        for collection in ("events", "articles", "links", "reviews"):
            self.db[collection].find.return_value = iter([])
        view = merged.snapshot.__wrapped__((7, 0), "Canonical")
        self.assertTrue(view["events"].empty)
        self.db.merged_events.find.assert_not_called()

    def test_merged_reads_one_snapshot_and_hides_simulation_links(self):
        self.db.head.find.return_value.append({"_id": "merged", "revision": 2})
        self.db.merged_events.find.return_value = [{"event_id": "a", "region": "Hanoi"}]
        self.db.merged_links.find.return_value = [{"event_id": "a", "article_key": "k"}]
        self.db.merged_articles.find.return_value = [
            {"article_key": "k", "url": "https://simulation.invalid/k", "title": "Title"}
        ]
        self.db.merged_reviews.find.return_value = [
            {"article_key": "k", "reasons": ["upstream_scope_uncertain"]}
        ]
        view = merged.snapshot.__wrapped__((7, 2), "Merged")
        self.db.client.start_session.assert_called_once_with(snapshot=True)
        session = self.db.head.find.call_args.kwargs["session"]
        for name in ("merged_events", "merged_links", "merged_articles", "merged_reviews"):
            self.assertIs(self.db[name].find.call_args.kwargs["session"], session)
        self.db.events.find.assert_not_called()
        self.assertEqual(view["events"].iloc[0].area_label, "Hanoi")
        row = view["reviews"].iloc[0]
        self.assertEqual(row.title, "Title")
        self.assertEqual(row.review_category, "uncertain_scope")
        self.assertIsNone(row.url)

    def test_counts_exclude_duplicates_and_reject_stale_revisions(self):
        self.db.catalog.aggregate.return_value = [
            {"_id": {"label": "accident", "duplicate": False}, "n": 4},
            {"_id": {"label": "accident", "duplicate": True}, "n": 2},
            {"_id": {"label": "uncertain", "duplicate": False}, "n": 1},
        ]
        counts = merged.pipeline_counts.__wrapped__(7)
        self.assertEqual(counts["silver"]["records"], 7)
        self.assertEqual(counts["filter"], {"records": 5, "accident": 4, "uncertain": 1})
        self.assertEqual(counts["extraction"]["input_matching"], 4)
        with self.assertRaisesRegex(RuntimeError, "Gold changed"):
            merged.pipeline_counts.__wrapped__(6)
        with self.assertRaisesRegex(RuntimeError, "Gold changed"):
            merged.uncertain(6)
