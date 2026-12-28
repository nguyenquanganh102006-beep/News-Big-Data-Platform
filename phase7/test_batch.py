from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock

import polars as pl

from phase7.batch import BatchProposal, BatchWindow, process_window, publish_partition
from phase7.gold import RevisionConflict
from phase7.relay import envelope
from phase7.stream import normalize


class BatchTests(TestCase):
    def test_prior_batch_cannot_hide_frozen_stream_evidence(self):
        from a2.processing import version
        from phase7.batch import cached_features
        from phase7.storage import Medallion
        from phase7.test_stream import MemoryFiles
        storage = Medallion(MemoryFiles())
        feature = {"article_key": "a", "input_fingerprint": "raw", "processing_version": version(),
                   "country_method": "article_dateline", "body_fetch_status": "existing"}
        path = storage.publish("silver/stream", "2026-12-28/01", "fixture", [feature])
        old = {"_id": "a", "raw_fingerprint": "raw", "country_method": "text_context",
               "duplicate_status": "unique", "silver_manifest": path}
        stale = dict(old)
        cached_features(storage, {"a": stale}, {"a": "newer"})
        self.assertEqual(stale["country_method"], "text_context")
        cached_features(storage, {"a": old}, {"a": "raw"})
        self.assertEqual(old["country_method"], "article_dateline")
        self.assertEqual(old["feature_manifest"], path)

    def test_frozen_window_rejects_new_content_but_allows_replay(self):
        from phase7.batch import validate_inputs
        observed = {"a": dict(revision=9, input_fingerprint="new")}
        validate_inputs(observed, {"a": "new"}, 8)
        validate_inputs(observed, {"b": "other"}, 8)
        with self.assertRaises(RevisionConflict):
            validate_inputs(observed, {"a": "old"}, 8)

    def test_only_retry_transient_webhdfs_failures(self):
        from phase7.relay import transient_hdfs
        self.assertTrue(transient_hdfs(Mock(status_code=403, text="SafeModeException")))
        self.assertTrue(transient_hdfs(Mock(status_code=503)))
        self.assertFalse(transient_hdfs(Mock(status_code=403, text="AccessControlException")))

    def setUp(self):
        self.window = BatchWindow.incremental(datetime(2026, 12, 28, 8, tzinfo=timezone.utc))

    def test_revision_conflict_recomputes_against_stream_commit(self):
        store = Mock()
        store.snapshot.side_effect = [(1, {"events": []}), (2, {"events": [{"_id": "stream"}]})]
        store.commit.side_effect = [RevisionConflict(), 3]
        seen = []

        def build(_, revision, snapshot):
            seen.append((revision, snapshot["events"]))
            return BatchProposal({}, {}, lambda: None)

        self.assertEqual(publish_partition(store, "batch-a", self.window, build), 3)
        self.assertEqual(seen, [(1, []), (2, [{"_id": "stream"}])])

    def test_silver_failure_prevents_gold_commit(self):
        store = Mock()
        store.snapshot.return_value = (1, {})
        publish = Mock(side_effect=OSError("storage unavailable"))
        with self.assertRaises(OSError):
            publish_partition(store, "batch-a", self.window,
                lambda *_: BatchProposal({}, {}, publish))
        store.commit.assert_not_called()

    def test_batch_runs_a2_feature_and_l1_order(self):
        article = dict(source="vnexpress", title="Xe tải va chạm xe máy, một người tử vong",
                       link="https://vnexpress.net/thu-nghiem-1234567.html", pub_date="2026-12-28T07:00:00Z",
                       description="Tai nạn tại Hà Nội làm một người tử vong.", content="")
        message = envelope(article, "bronze/test", {"sha256": "abc"}, 0)
        raw, fingerprint, _ = normalize(message, None)
        frame = pl.DataFrame([dict(raw, input_fingerprint=fingerprint)], infer_schema_length=None)
        with TemporaryDirectory() as directory:
            silver = process_window(frame, self.window, Path(directory), enrich=False)
        self.assertEqual(silver.height, 1)
        self.assertEqual(silver["duplicate_status"].item(), "unique")
        self.assertEqual(silver["article_key"].item(), raw["article_key"])
