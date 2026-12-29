"""The stream catalog and the frozen batch window must yield identical revisions."""

from copy import deepcopy
from unittest import TestCase
from unittest.mock import Mock, patch

from news_platform.batch.pipeline import BatchWindow, run_window
from news_platform.common.state import window_rows
from news_platform.streaming.worker import InvalidArticle, normalize
from tests.integration.test_stream import article, message
from datetime import datetime, timezone


class CaptureTests(TestCase):
    def test_merge_order_stale_enrichment_and_provenance(self):
        captures = [
            article(title="new", content=""),
            article(title="stale", content="body", crawled_at="2026-06-14T09:00:00Z"),
            article(title="corrected", content="", crawled_at="2026-06-14T11:00:00Z"),
            article(title="corrected", content="", crawled_at="2026-06-14T12:00:00Z"),
            article(title="stale", content="older body", crawled_at="2026-06-14T08:00:00Z"),
        ]
        previous = None
        for index, item in enumerate(captures):
            before = deepcopy(previous)
            raw, digest, provenance = normalize(message(item, index), previous)
            self.assertEqual(previous, before)
            if index == 1:
                self.assertEqual(raw["title"], "new")
                self.assertEqual(raw["content"], "body")
            previous = dict(
                raw_observation=raw, raw_fingerprint=digest, bronze_reference=provenance
            )
        self.assertEqual(raw["title"], "corrected")
        self.assertEqual(raw["content"], "body")
        self.assertEqual(raw["_body_observed_at"], "2026-06-14T09:00:00+00:00")
        self.assertEqual(raw["_bronze_observed_at"], "2026-06-14T12:00:00+00:00")
        self.assertTrue(provenance.endswith("#2"))
        storage = Mock()
        storage.rows.side_effect = [captures[:2], captures[2:]]
        self.assertEqual(
            window_rows(storage, [("a", {}), ("b", {})]),
            [dict(raw, input_fingerprint=digest)],
        )

    def test_unique_sorted_keys_and_replay(self):
        rows = [article(link=f"https://vnexpress.net/test-{i}.html") for i in range(270)]
        storage = Mock()
        storage.rows.return_value = rows
        first = window_rows(storage, [("a", {})])
        replay = window_rows(storage, [("a", {}), ("b", {})])
        self.assertEqual(first, replay)
        self.assertEqual(len(first), 270)
        keys = [row["article_key"] for row in first]
        self.assertEqual(keys, sorted(set(keys)))

    def test_wrong_key_and_malformed_shards_are_rejected_before_publication(self):
        with self.assertRaises(InvalidArticle):
            normalize(dict(message(article()), article_key="forged"), None)
        storage, store = Mock(), Mock()
        storage.manifests.return_value = [("bronze/manifest", {"sha256": "mock"})]
        storage.dependencies = []
        storage.revisit = False
        storage.rows.return_value = [article(), article(pub_date="invalid")]
        store.db.revisions.find_one.return_value = None
        window = BatchWindow.incremental(datetime(2026, 6, 15, tzinfo=timezone.utc))
        with patch("news_platform.common.processing.version", return_value="test"):
            with self.assertRaisesRegex(ValueError, "bronze/manifest#1"):
                run_window(store, storage, window, enrich=False)
        storage.publish.assert_not_called()
        store.commit.assert_not_called()
