"""Profiling must leave the A2 oracle and domain mutations unchanged."""
from contextlib import contextmanager
from unittest import TestCase
from unittest.mock import MagicMock, patch

from bson import BSON
import polars as pl

from a2 import gold as oracle
from a2.metrics import observe_stages, measured
from phase7 import a2_kernel, gold
from phase7.test_lineage import silver


class ProfilingTests(TestCase):
    def setUp(self):
        self.spans = {}

    @contextmanager
    def record(self, name):
        span = {}
        self.spans.setdefault(name, []).append(span)
        yield span

    def test_observer_is_reset_after_exception(self):
        with self.assertRaises(ZeroDivisionError), observe_stages(self.record):
            measured("filtering", lambda: 1 / 0)
        measured("filtering", lambda: None)
        self.assertEqual(self.spans["filtering"], [{"rows": 1}])

    def test_candidate_timing_preserves_oracle(self):
        frame = pl.DataFrame([silver("a", 6), silver("b", 7)])
        original = oracle.MatchingService, oracle.CanonicalRepository

        def mutations():
            upserts, deletes = a2_kernel.propose_gold(
                {}, frame, 4, settings={"semantic_model": None})
            return {name: {row["_id"]: a2_kernel.public(row) for row in rows}
                    for name, rows in upserts.items()}, deletes

        with patch.object(a2_kernel, "ENABLED", False):
            baseline = mutations()
        with patch.object(a2_kernel, "ENABLED", True), patch.object(a2_kernel, "stage", self.record):
            self.assertEqual(mutations(), baseline)
        self.assertEqual(original, (oracle.MatchingService, oracle.CanonicalRepository))
        self.assertEqual(len(self.spans["candidate_scoring"]), 2)
        self.assertEqual(self.spans["candidate_retrieval"], [{"candidates": 0}, {"candidates": 1}])
        self.assertEqual(self.spans["matching"], [{"rows": 2}])

    def test_batch_reads_all_l2_but_limits_catalog_and_extracted(self):
        db = MagicMock()
        db.__getitem__.side_effect = {name: MagicMock() for name in gold.TABLES}.__getitem__
        store = gold.GoldStore(db)
        store._transaction = lambda f: f(None)
        store.snapshot(input_keys=["a", "b"])
        for table in gold.TABLES:
            query = db[table].find.call_args.args[0]
            self.assertEqual(query, {"_id": {"$in": ["a", "b"]}}
                             if table in ("catalog", "extracted") else {})
        with self.assertRaises(ValueError):
            store.snapshot(article_key="a", input_keys=["a"])

    def test_bson_payload_and_conflict_accounting(self):
        store = gold.GoldStore(MagicMock())
        docs = {"catalog": [{"_id": "a", "raw": {"value": None}}], "links": []}
        store._transaction = MagicMock(side_effect=[(3, docs), gold.RevisionConflict()])
        with patch.object(gold, "ENABLED", True), patch.object(gold, "stage", self.record):
            self.assertEqual(store.snapshot(), (3, docs))
            with self.assertRaises(gold.RevisionConflict):
                store.commit("test", 3, {}, {}, source="stream")
        self.assertEqual(self.spans["gold_snapshot"][0]["documents"], 1)
        self.assertEqual(self.spans["snapshot_accounting"][0]["bson_bytes"],
                         len(BSON.encode(docs["catalog"][0])))
        self.assertEqual(self.spans["gold_transaction"][0]["revision_conflicts"], 1)
