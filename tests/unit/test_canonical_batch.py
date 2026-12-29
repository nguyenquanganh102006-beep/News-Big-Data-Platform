from copy import deepcopy
from datetime import timedelta
import unittest
from unittest.mock import Mock, patch

import polars as pl

from news_platform.batch.pipeline import BatchProposal, publish_partition
from news_platform.config import MatchConfig
from news_platform.database.gold import GoldStore, RevisionConflict
from news_platform.matching.adapter import prepare_article
from news_platform.matching.kernel import propose_gold
from news_platform.matching.matching import decide_match
from news_platform.matching.service import MatchingService
from news_platform.matching.similarity import TextModel
from news_platform.matching.snapshot import Members, SnapshotRepository


def row(key, **changes):
    article = dict(
        article_key=key,
        source="test",
        link=f"https://example.com/{key}",
        title="Xe tải va chạm xe máy tại Hà Nội",
        description="Tai nạn ở quận Cầu Giấy.",
        pub_date="2026-11-04T12:00:00+07:00",
        province="Hà Nội",
        district="Cầu Giấy",
        vehicles=["xe tải", "xe máy"],
        fatalities=2,
        review_reasons=[],
        accident_label="accident",
        is_duplicate=False,
    )
    return {**article, **changes}


def build(snapshot, *articles):
    return propose_gold(
        snapshot, pl.DataFrame(articles), 72, settings={"semantic_model": None}, reconcile=True
    )


class CanonicalBatchTests(unittest.TestCase):
    def test_replay_correction_and_review(self):
        records = [row("a"), row("b"), row("c", province=None), row("a")]
        snapshot, _ = build({}, *records)
        self.assertEqual(len(snapshot["articles"]), 3)
        self.assertEqual(len(snapshot["events"]), 1)
        self.assertEqual(len(snapshot["links"]), 2)
        self.assertEqual([r["_id"] for r in snapshot["reviews"]], ["c"])
        before = deepcopy(snapshot)
        changes, removed = build(snapshot, *records)
        self.assertFalse(any(changes.values()) or any(removed.values()))
        changes, removed = build(snapshot, row("b", district="Ba Đình"))
        [link] = changes["links"]
        self.assertEqual(link["_id"], "b")
        self.assertNotEqual(link["event_id"], snapshot["events"][0]["event_id"])
        self.assertFalse(any(removed.values()))
        self.assertEqual(snapshot, before)

    def test_anchor_retraction_reassigns_survivor(self):
        snapshot, _ = build({}, row("a"), row("b"))
        changes, removed = build(snapshot, row("a", is_duplicate=True))
        self.assertEqual(removed["articles"], ["a"])
        self.assertEqual(removed["links"], ["a"])
        self.assertEqual(removed["events"], [snapshot["events"][0]["_id"]])
        [event] = changes["events"]
        self.assertEqual(event["anchor_article_key"], "b")
        self.assertEqual(event["article_count"], 1)
        self.assertEqual(changes["links"][0]["event_id"], event["_id"])

    def test_matching_failure_preserves_snapshot_and_prevents_publication(self):
        snapshot, _ = build({}, row("a"))
        before = deepcopy(snapshot)
        store, save = Mock(), Mock()
        store.snapshot.return_value = 7, snapshot

        def proposal(window, revision, state):
            return BatchProposal(*build(state, row("a", fatalities=9)), save)

        with patch.object(MatchingService, "decide", side_effect=RuntimeError("matching failed")):
            with self.assertRaisesRegex(RuntimeError, "matching failed"):
                publish_partition(store, "batch-test", None, proposal)
        save.assert_not_called()
        store.commit.assert_not_called()
        self.assertEqual(snapshot, before)

    def test_invalid_keys_and_unrelated_collections_rejected_before_transaction(self):
        store = GoldStore(Mock())
        with patch.object(store, "_transaction") as transaction:
            for name, keys in (("articles", [None]), ("catalog", ["a", "a"]), ("unrelated", ["a"])):
                with self.subTest(name=name, keys=keys), self.assertRaises(ValueError):
                    store.commit(
                        "batch-test", 1, {name: [{"_id": k} for k in keys]}, {}, source="batch"
                    )
            transaction.assert_not_called()

    def test_revision_fence_blocks_concurrent_batch(self):
        db = Mock()
        db.revisions.find_one.return_value = None
        db.head.update_one.return_value.matched_count = 0
        store = GoldStore(db)
        with patch.object(store, "_transaction", side_effect=lambda action: action("session")):
            with self.assertRaises(RevisionConflict):
                store.commit("batch-test", 7, {"articles": [{"_id": "a"}]}, {}, source="batch")
        db.revisions.insert_one.assert_not_called()


class MatchingContractTests(unittest.TestCase):
    def test_shared_service_preserves_phase_three_decision(self):
        article = prepare_article(row("a"))
        model = TextModel([article["text"]], semantic_model=None)
        service = MatchingService()
        actual = service.decide(article, SnapshotRepository({}), {}, model)
        expected = decide_match(article, [], model, MatchConfig())
        self.assertEqual({k: actual[k] for k in expected}, expected)
        self.assertEqual(actual["model_fingerprint"], model.fingerprint)

    def test_stream_and_batch_inclusive_past_only_radii(self):
        snapshot, _ = build({}, row("a"))
        repo = SnapshotRepository(snapshot)
        repo.past_only = True
        anchor = prepare_article(row("a"))
        for hours in (4, 72):
            config = MatchConfig(radius_hours=hours, followup_radius_hours=hours)
            for delta, count in ((-1, 0), (0, 1), (hours, 1), (hours + 0.001, 0)):
                with self.subTest(hours=hours, delta=delta):
                    probe = dict(
                        anchor,
                        article_key="probe",
                        published_at=anchor["published_at"] + timedelta(hours=delta),
                    )
                    self.assertEqual(len(repo.find_candidates(probe, config, Members(repo))), count)
