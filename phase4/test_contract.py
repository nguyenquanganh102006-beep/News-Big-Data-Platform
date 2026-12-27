"""Pure contract checks by default. No service, model, or production data required."""
from copy import deepcopy
import importlib.util
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

from . import model, report, sql


STAMP = "2026-10-01T00:00:00.000001+00:00"


def fixture(count=2):
    state = model.empty()
    state["events"]["e"] = dict(event_id="e", anchor_article_key="a0", province="Hà Nội",
                               anchor_published_at=STAMP, article_count=count, total_injuries=1)
    for i in range(count):
        key = f"a{i}"
        payload = dict(article_key=key, source="test", link=f"https://example.test/{key}",
                       title="Va chạm xe máy", pub_date=STAMP, province="Hà Nội", vehicles=["xe máy"])
        state["articles"][key] = dict(article_key=key, event="e", link={"event_id": "e"},
                                     review=None, published_at=STAMP, extraction_payload=model.encode(payload))
    state["articles"]["r"] = dict(article_key="r", event=None, link=None,
                                  review={"status": "pending"}, published_at=STAMP)
    return state


class StateTests(unittest.TestCase):
    def test_precise_utc_range(self):
        self.assertEqual(model.micros(STAMP), model.micros("2026-10-01T07:00:00.000001+07:00"))
        self.assertEqual(model.micros(STAMP) - model.micros("2026-10-01T00:00:00Z"), 1)

    def test_revision_membership_and_replay(self):
        old = fixture()
        current = fixture(1)
        current["revisions"]["rev"] = {"article_key": "a0", "previous": "original"}
        self.assertNotEqual(model.validate(old), model.validate(current))
        delta = model.diff(old, current)
        self.assertIsNone(delta["articles"]["a1"])
        self.assertNotIn("r", delta["articles"])
        for _ in range(2):
            model.apply(old, delta)
            self.assertEqual(model.validate(old), model.validate(current))
            self.assertEqual(model.diff(old, current), model.empty())
        original_hash = model.validate(current)
        current["events"]["e"]["total_injuries"] = 2
        self.assertNotEqual(original_hash, model.validate(current))

    def test_invalid_membership_or_aggregate(self):
        for table, key, change in [
            ("articles", "a0", dict(event="missing")),
            ("articles", "a0", dict(link={"event_id": "other"})),
            ("articles", "a0", dict(review={"status": "pending"})),
            ("articles", "r", dict(review=None)),
            ("events", "e", dict(article_count=3)),
            ("events", "e", dict(anchor_article_key="r")),
        ]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                state = fixture()
                state[table][key].update(change)
                model.validate(state)


class AdapterTests(unittest.TestCase):
    def test_candidate_bounds_and_empty_catalog(self):
        # Check only the persistence boundary. D0 uses the actual location and retrieval code.
        db = MagicMock()
        db.catalog.return_value = []
        article = dict(province="Hà Nội", published_at=STAMP)
        stub = MagicMock()
        imports = {name: stub for name in ("events.adapter", "events.location", "events.retrieval", "polars")}
        with patch.dict("sys.modules", imports):
            for hours in (4, 72):
                rows, metrics = model.candidates(db, article, hours)
                end = model.micros(STAMP)
                db.catalog.assert_called_with(article["province"], end - hours * 3_600_000_000, end)
                db.members.assert_not_called()
                self.assertEqual(rows, [])
                self.assertEqual(metrics["candidates_avg"], 0)

    def test_sql_bindings_and_null_geography(self):
        state = fixture()
        event = state["events"]["e"]
        row = sql.values("events", "e", event)
        self.assertEqual(row[:-1], ("e", "a0", event["province"], model.micros(STAMP)))
        self.assertEqual(json.loads(row[-1]), event)
        self.assertIsNone(sql.values("articles", "r", state["articles"]["r"])[1])
        db = sql.SQL.__new__(sql.SQL)
        db.read = MagicMock(return_value=[(row[-1],)])
        self.assertEqual(db.catalog(None, 1, 4), [event])
        stmt, params = db.read.call_args.args
        self.assertIn("province IS NULL", stmt)
        self.assertEqual(params, [1, 4])
        db.catalog(..., 1, 4)
        self.assertNotIn("province", db.read.call_args.args[0])
        db.members(["e", "f"], 1, 4)
        self.assertEqual(db.read.call_args.args[1], ["e", "f", 1, 4])

    def test_postgres_placeholder_and_upsert(self):
        with self.assertRaises(ValueError):
            sql.SQL("postgres", "production")
        db = sql.SQL.__new__(sql.SQL)
        db.pg = True
        db.transaction = MagicMock()
        cursor = db.transaction.return_value.__enter__.return_value.cursor.return_value
        delta = fixture(1)
        delta["articles"]["obsolete"] = None
        db.write(delta)
        self.assertIn("DELETE FROM articles", cursor.executemany.call_args_list[0].args[0])
        insert, values = cursor.execute.call_args.args
        self.assertIn("ON CONFLICT", insert)
        self.assertEqual(insert.count("%s"), len(values))

    def test_mongo_operations_without_server(self):
        # Load the adapter in isolation so this also works without the optional Python driver.
        fake = MagicMock()
        spec = importlib.util.spec_from_file_location("phase4._test_mongo", Path(__file__).with_name("mongo.py"))
        mod = importlib.util.module_from_spec(spec)
        with patch.dict("sys.modules", {"pymongo": fake, "pymongo.write_concern": fake,
                                        "pymongo.read_concern": fake}):
            spec.loader.exec_module(mod)
        with self.assertRaises(ValueError):
            mod.Mongo("production")
        mongo = mod.Mongo.__new__(mod.Mongo)
        mongo.db, mongo.client = MagicMock(), MagicMock()
        delta = fixture()
        delta["revisions"]["rev"] = None
        before = deepcopy(delta)
        mongo.write(delta)
        self.assertEqual(before, delta)
        session = mongo.client.start_session.return_value.__enter__.return_value
        session.start_transaction.assert_called_once()
        fake.WriteConcern.assert_called_with(w="majority", j=True)
        fake.DeleteOne.assert_called_once_with({"_id": "rev"})
        event = fake.ReplaceOne.call_args_list[0]
        self.assertTrue(event.kwargs["upsert"])
        self.assertEqual(event.args[1]["_ts"], model.micros(STAMP))
        mongo.catalog(None, 1, 4)
        self.assertEqual(mongo.db.events.find.call_args.args[0],
                         {"province": None, "_ts": {"$gte": 1, "$lte": 4}})
        mongo.catalog(..., 1, 4)
        self.assertNotIn("province", mongo.db.events.find.call_args.args[0])
        mongo.members(["e"], 1, 4)
        self.assertEqual(mongo.db.articles.find.call_args.args[0]["event"], {"$in": ["e"]})


class ReportTests(unittest.TestCase):
    def setUp(self):
        self.gate = dict(database="duckdb", dataset="S", dataset_hash="sample", workload="D0",
                         scenario="verify", concurrency=1, repetition=1, status="passed",
                         correctness=True, error_count=0)
        self.trials = [dict(self.gate, workload="D2", scenario="4h", repetition=i, queries_s=v)
                       for i, v in enumerate((999, 1, 8, 3))]

    def test_repetitions_and_scope(self):
        rows = [self.gate, *self.trials]
        probe = report.summarize(rows, True)[-1]
        self.assertEqual((probe["queries_s_min"], probe["queries_s"], probe["queries_s_max"]), (1, 3, 8))
        self.assertEqual(report.summarize(rows, False)[-1]["status"], "Sơ bộ")
        for cases in (rows[1:], rows[:-1], rows + [rows[-1]], [dict(self.gate, correctness=False), *self.trials],
                      [dict(self.gate, dataset_hash="wrong"), *self.trials]):
            self.assertNotIn("queries_s", report.summarize(cases, True)[-1])
        self.assertEqual(len(report.group(rows + [dict(rows[-1], concurrency=5)], report.CELL)), 3)


@unittest.skipUnless(os.getenv("PHASE4_INTEGRATION") == "1", "Explicit isolated Phase 4 run required")
class EmbeddedTests(unittest.TestCase):
    def test_round_trip_rollback_and_idempotency(self):
        with TemporaryDirectory() as directory, patch.dict(os.environ, PHASE4_DB_DIR=directory):
            db = model.open_adapter("duckdb", "p4_test")
            try:
                db.initialize()
                state = fixture(17)
                db.write(state)
                instant = model.micros(STAMP)
                self.assertEqual(db.catalog("Hà Nội", instant, instant), [state["events"]["e"]])
                self.assertEqual(db.catalog(..., 0, instant-1), [])
                self.assertEqual(len(db.members(["e"], instant, instant)), 17)
                with self.assertRaises(RuntimeError):
                    with db.transaction() as connection:
                        connection.execute("DELETE FROM articles")
                        raise RuntimeError("abort")
                self.assertEqual(db.export(), state)
                after = fixture(1)
                delta = model.diff(state, after)
                for _ in range(2):
                    db.write(delta)
                    self.assertEqual(model.validate(db.export()), model.validate(after))
                db.reset()
                self.assertEqual(db.export(), model.empty())
                bulk = model.empty()
                for i in range(16):
                    key, event = f"key{i}", f"id{i}"
                    bulk["events"][event] = dict(after["events"]["e"], event_id=event, anchor_article_key=key)
                    bulk["articles"][key] = dict(after["articles"]["a0"], article_key=key, event=event,
                                                 link={"event_id": event})
                db.write(bulk)
                db.write(bulk)
                self.assertEqual(model.validate(db.export()), model.validate(bulk))
            finally:
                db.close()
