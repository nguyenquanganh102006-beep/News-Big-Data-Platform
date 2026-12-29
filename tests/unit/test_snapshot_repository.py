from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
from unittest import TestCase

from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article
from news_platform.matching.snapshot import Members, SnapshotRepository


def article(key, hours=0, **extra):
    stamp = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(hours=hours)
    row = dict(
        article_key=key,
        source="test",
        link=f"https://news.example/{key}",
        title="Truck crash on Central Avenue",
        description="Police confirmed two people injured in the crash.",
        vehicles=["truck"],
        injuries=2,
        country="United States",
        city="Philadelphia",
        pub_date=stamp.isoformat(),
    )
    return prepare_article({**row, **extra}, key)


def assign(repo, item, event_id=None):
    repo.insert_article(item)
    decision = (
        {"decision": "matched", "event_id": event_id, "score": 0.85}
        if event_id
        else {"decision": "new_event"}
    )
    return repo.save_assignment(item, decision, "cfg", "model")


def snapshot(repo):
    return json.loads(
        json.dumps(
            {
                name: [dict(doc, _id=key, revision=9) for key, doc in rows.items()]
                for name, rows in repo.rows.items()
            },
            default=lambda x: x.isoformat(),
        )
    )


class SnapshotRepositoryTests(TestCase):
    def test_past_only_cutoff_and_foreign_location(self):
        repo = SnapshotRepository({})
        event = assign(repo, article("seed"))
        assign(repo, article("future", 5, injuries=7), event)
        repo.refresh_event(event, Members(repo))
        config = MatchConfig(radius_hours=4, followup_radius_hours=4)
        for at in (-1, 5):
            self.assertEqual(repo.find_candidates(article("probe", at), config, Members(repo)), [])
        self.assertEqual(
            repo.find_candidates(article("probe", 1, city="Atlanta"), config, Members(repo)), []
        )
        [result] = repo.find_candidates(article("probe", 4), config, Members(repo))
        self.assertEqual(result["event_id"], event)
        self.assertEqual([m["article_key"] for m in result["members"]], ["seed"])
        self.assertEqual(repo.events[event]["total_injuries"], 7)
        self.assertEqual(repo.events[event]["article_count"], 2)

    def test_seed_preserves_snapshot_and_evidence(self):
        original = SnapshotRepository({})
        event = assign(original, article("a"))
        original.refresh_event(event, Members(original))
        pending = article("b", 1)
        original.insert_article(pending)
        original.save_review(pending, {"decision": "needs_review", "reasons": ["conflict"]})
        state = snapshot(original)
        state["articles"][0]["field_timestamps"] = '{"injuries":"2026-01-04T00:00:00+00:00"}'
        before = deepcopy(state)
        repo = SnapshotRepository(state)
        assign(repo, article("c", 2, injuries=8), event)
        repo.refresh_event(event, Members(repo))
        self.assertEqual(repo.events[event]["total_injuries"], 2)
        self.assertEqual(repo.counts()["pending_reviews"], 1)
        self.assertEqual(repo.reviews["b"]["review_id"], original.reviews["b"]["review_id"])
        self.assertEqual(state, before)
        self.assertEqual(repo.read_articles(["a"])["a"]["city"], "Philadelphia")
        self.assertEqual(repo.read_articles(["a"])["a"]["vehicles"], ["truck"])

    def test_reindex_after_anchor_retraction(self):
        repo = SnapshotRepository({})
        event = assign(repo, article("anchor"))
        repo.events.pop(event)
        repo.articles.pop("anchor")
        repo.links.pop("anchor")
        repo.reindex()
        self.assertEqual(
            repo.find_candidates(article("probe", 1), MatchConfig(), Members(repo)), []
        )
        self.assertEqual(event, assign(repo, article("anchor")))
        with self.assertRaises(ValueError):
            assign(repo, article("anchor"))
