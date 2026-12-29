"""Offline parity checks. The live CLI separately verifies MongoDB transactions."""

from copy import deepcopy
import os
import re
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import MagicMock, patch

from news_platform.matching.kernel import propose_gold
from tests.integration.check_dispatch import canonical, exercise
from news_platform.database.gold import RevisionConflict, TABLES


class InMemoryStore:
    def __init__(self):
        self.rows = {name: {} for name in TABLES}
        self.changes = []
        self.db = MagicMock()
        self.db.catalog.find_one.side_effect = lambda q: self.rows["catalog"].get(q["_id"])
        self.db.revisions.find_one.side_effect = lambda q: next(
            (
                doc
                for doc in self.changes
                if re.match(q["operation_id"]["$regex"], doc["operation_id"])
            ),
            None,
        )
        self.db.revisions.find.return_value.sort.side_effect = lambda *_: deepcopy(self.changes)

    def snapshot(self, *, article_key=None):
        return len(self.changes), {key: list(group.values()) for key, group in self.rows.items()}

    def commit(self, operation, revision, upserts, deletes, *, source):
        if revision != len(self.changes):
            raise RevisionConflict()
        for name, rows in upserts.items():
            for row in rows:
                self.rows[name][row["_id"]] = dict(row, revision=revision + 1)
        for name, keys in deletes.items():
            for key in keys:
                self.rows[name].pop(key, None)
        self.changes.append(
            dict(
                _id=revision + 1,
                operation_id=operation,
                source=source,
                committed_at=None,
                upserts=upserts,
                deletes=deletes,
            )
        )
        return revision + 1


class DispatchParityTests(TestCase):
    def test_operational_clocks_only(self):
        doc = {
            "_id": "a",
            "revision": 3,
            "assigned_at": 12,
            "published_at": 45,
            "evidence": {"updated_at": 6},
        }
        expected = dict(doc)
        del expected["assigned_at"]
        self.assertEqual(canonical({"articles": [doc]}), {"articles": [expected]})

    def test_dispatch_with_revisions_and_replay(self):
        # Offline unit test only. The MongoDB CLI runs the original semantic model.
        with (
            patch(
                "news_platform.streaming.worker.stream_snapshot",
                side_effect=lambda store, key, _: store.snapshot(article_key=key),
            ),
            patch.dict(os.environ, {"PHASE77_WORKERS": "4"}),
            patch(
                "news_platform.streaming.worker.propose_gold",
                side_effect=lambda *a: propose_gold(*a, settings={"semantic_model": None}),
            ),
        ):
            with TemporaryDirectory() as directory:
                reference = exercise(InMemoryStore(), directory, parallel=False)
            with TemporaryDirectory() as directory:
                result = exercise(InMemoryStore(), directory, parallel=True)
        self.assertEqual(result["sha256"], reference["sha256"])
        self.assertEqual(result["rejections"], reference["rejections"])
        self.assertEqual(result["conflicts"], [2])
        self.assertEqual(len(result["interruptions"]), 4)
