from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock, patch

import polars as pl

from news_platform.batch.pipeline import (
    BatchProposal,
    BatchWindow,
    process_window,
    publish_partition,
)
from news_platform.database.gold import RevisionConflict
from news_platform.streaming.relay import envelope
from news_platform.streaming.worker import normalize


class BatchTests(TestCase):
    def test_accident_only_l1_then_extraction_and_l2_replay(self):
        from news_platform.common import processing
        from news_platform.matching.kernel import propose_gold
        from tests.integration.check_parity import fixtures
        from news_platform.streaming.worker import features
        from tests.integration.test_stream import article, message
        from news_platform.preprocessing.history_dedup import history_duplicates

        _, original, copy = fixtures()
        for row in (original, copy):
            row["title"] = "Two people killed in car crash on Interstate 95 in Philadelphia"
            row["content"] = (
                "At 8:30 am on June 14, a car and a truck collided on Interstate 95 in Philadelphia. "
                + row["content"]
            )
        update = dict(
            original,
            link="https://6abc.com/phase7-other.html",
            pub_date="2026-06-14T12:00:00+00:00",
            description="Philadelphia police identified both people killed in the crash.",
            content="Two people died when a car and a truck collided on Interstate 95 in Philadelphia, Pennsylvania at 8:30 am on June 14. "
            "Officials closed the road and diverted traffic for several hours.",
        )
        rows = [original, copy, update] + [
            article(link=f"https://vnexpress.net/sport-{1000000 + i}.html") for i in range(9)
        ]
        inputs = []
        for i, item in enumerate(rows):
            raw, fingerprint, _ = normalize(message(item, i), None)
            inputs.append(dict(raw, input_fingerprint=fingerprint))
        window = BatchWindow.incremental(datetime(2026, 6, 15, tzinfo=timezone.utc))
        frame = pl.DataFrame(inputs, infer_schema_length=None)
        with TemporaryDirectory() as folder:
            path = Path(folder)
            raw, fp, _ = normalize(message(original), None)
            stream = features(raw, fp, {}, path, False).row(0, named=True)
            self.assertEqual(stream["duplicate_status"], "unchecked")
            cached = {
                stream["article_key"]: stream,
                inputs[-1]["article_key"]: dict(
                    stream,
                    input_fingerprint="before correction",
                    duplicate_of_article_key="old",
                    is_duplicate=True,
                ),
            }
            trace = []

            def dedup(accidents):
                trace.append("L1")
                self.assertEqual(accidents.height, 3)
                self.assertEqual(set(accidents["accident_label"]), {"accident"})
                return history_duplicates(accidents)

            def stage(name, fn):
                def capture(*args, **kwargs):
                    trace.append(name)
                    return fn(*args, **kwargs)

                return capture

            with (
                patch(
                    "news_platform.common.processing.classify_article",
                    stage("filter", processing.classify_article),
                ),
                patch("news_platform.preprocessing.history_dedup.history_duplicates", dedup),
                patch(
                    "news_platform.common.processing.extract_frame",
                    stage("extract", processing.extract_frame),
                ),
            ):
                silver = process_window(frame, window, path, enrich=False, cached=cached)
            self.assertEqual(trace, ["filter"] * 11 + ["L1", "extract", "extract"])
            self.assertEqual(silver.height, 12)
            self.assertEqual(silver["is_duplicate"].sum(), 1)
            self.assertEqual(silver["duplicate_of_article_key"][1], stream["article_key"])
            self.assertTrue(silver["extraction_evidence"][1])
            self.assertEqual(silver["duplicate_status"][-1], "not_applicable")
            self.assertIsNone(silver["duplicate_of_article_key"][-1])
            self.assertEqual(silver["extraction_evidence"][0], stream["extraction_evidence"])
            settings = {"semantic_model": None}
            changes, _ = propose_gold({}, silver, 72, settings=settings, reconcile=True)
            self.assertEqual(len(changes["articles"]), 2)
            self.assertEqual(len(changes["links"]), 2)
            self.assertEqual(len(changes["events"]), 1)
            upserts, deletes = propose_gold(changes, silver, 72, settings=settings, reconcile=True)
            self.assertFalse(any(upserts.values()) or any(deletes.values()))

    def test_prior_batch_cannot_hide_frozen_stream_evidence(self):
        from news_platform.common.processing import version
        from news_platform.batch.pipeline import cached_features
        from news_platform.storage.medallion import Medallion
        from tests.integration.test_stream import MemoryFiles

        storage = Medallion(MemoryFiles())
        feature = {
            "article_key": "a",
            "input_fingerprint": "raw",
            "processing_version": version(),
            "country_method": "article_dateline",
            "body_fetch_status": "existing",
        }
        path = storage.publish("silver/stream", "2026-12-28/01", "fixture", [feature])
        old = {
            "_id": "a",
            "raw_fingerprint": "raw",
            "country_method": "text_context",
            "duplicate_status": "unique",
            "silver_manifest": path,
        }
        stale = dict(old)
        cached_features(storage, {"a": stale}, {"a": "newer"})
        self.assertEqual(stale["country_method"], "text_context")
        cached_features(storage, {"a": old}, {"a": "raw"})
        self.assertEqual(old["country_method"], "article_dateline")
        self.assertEqual(old["feature_manifest"], path)

    def test_context_can_anchor_duplicates_but_is_not_republished(self):
        from tests.integration.check_parity import fixtures
        from tests.integration.test_stream import message

        _, original, copy = fixtures()
        original["pub_date"] = "2026-12-25T07:00:00+00:00"
        copy["pub_date"] = "2026-12-25T09:00:00+00:00"
        rows = []
        for item in (original, copy):
            raw, fingerprint, _ = normalize(message(item), None)
            rows.append(dict(raw, input_fingerprint=fingerprint))
        with TemporaryDirectory() as folder:
            frame = pl.DataFrame(rows, infer_schema_length=None)
            silver = process_window(frame, self.window, Path(folder), enrich=False)
        self.assertEqual(silver.height, 1)
        self.assertEqual(silver["article_key"].item(), rows[1]["article_key"])
        self.assertEqual(silver["duplicate_of_article_key"].item(), rows[0]["article_key"])

    def test_frozen_window_rejects_new_content_but_allows_replay(self):
        from news_platform.batch.pipeline import validate_inputs

        observed = {"a": dict(revision=9, input_fingerprint="new")}
        validate_inputs(observed, {"a": "new"}, 8)
        validate_inputs(observed, {"b": "other"}, 8)
        with self.assertRaises(RevisionConflict):
            validate_inputs(observed, {"a": "old"}, 8)

    def test_only_retry_transient_webhdfs_failures(self):
        from news_platform.streaming.relay import transient_hdfs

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
            publish_partition(
                store, "batch-a", self.window, lambda *_: BatchProposal({}, {}, publish)
            )
        store.commit.assert_not_called()

    def test_batch_runs_a2_feature_and_l1_order(self):
        article = dict(
            source="vnexpress",
            title="Xe tải va chạm xe máy, một người tử vong",
            link="https://vnexpress.net/thu-nghiem-1234567.html",
            pub_date="2026-12-28T07:00:00Z",
            description="Tai nạn tại Hà Nội làm một người tử vong.",
            content="",
        )
        message = envelope(article, "bronze/test", {"sha256": "abc"}, 0)
        raw, fingerprint, _ = normalize(message, None)
        frame = pl.DataFrame([dict(raw, input_fingerprint=fingerprint)], infer_schema_length=None)
        with TemporaryDirectory() as directory:
            silver = process_window(frame, self.window, Path(directory), enrich=False)
        self.assertEqual(silver.height, 1)
        self.assertEqual(silver["duplicate_status"].item(), "unique")
        self.assertEqual(silver["article_key"].item(), raw["article_key"])
