"""Exercise every Phase 7 report against a MongoDB snapshot or Bronze test shard."""
import json
from datetime import datetime, timezone
from pathlib import Path
import os
from contextlib import contextmanager
from uuid import uuid4
from pymongo import MongoClient
from types import SimpleNamespace
from unittest import TestCase, skipUnless

from phase7.analytics import (CAPABILITIES, CAPABILITY_PATH, LiveAnalytics, MongoAnalytics,
                              capture_metrics, _json_value)


@contextmanager
def seeded(docs, mark):
    from phase6.synchronization.changes import key
    with MongoClient(os.environ["PHASE7_TEST_MONGO_URI"], tz_aware=True,
                     serverSelectionTimeoutMS=5000) as client:
        db = client["test_capabilities_" + uuid4().hex]
        try:
            db.head.insert_one({"_id": "gold", "revision": 1})
            db.revisions.insert_one({"_id": 1, "committed_at": mark})
            for name, rows in docs.items():
                if rows:
                    db[name].insert_many([dict(r, _id=r.get("_id", r.get(key(name)))) for r in rows])
            yield MongoAnalytics(db)
        finally:
            client.drop_database(db.name)


requires_mongo = skipUnless(os.environ.get("PHASE7_TEST_MONGO_URI"), "Requires isolated MongoDB replica set")


class CapabilityTests(TestCase):
    @requires_mongo
    @skipUnless(Path("data_artifacts/phase6/datasets/S/manifest.json").exists(), "S fixture unavailable")
    def test_phase6_reference(self):
        from phase6.datasets import load
        from phase6.inventory import digest
        from phase6.time_kpi import PUBLISHED
        from phase6.validation import compare
        from phase6.v2.calendar import compare as period_comparison
        from phase7.analytics import SCHEMAS, UTC

        folder = Path("phase6/results/expected_queries")
        with seeded({k: v.to_dicts() for k, v in load("S").items()}, PUBLISHED) as view:
            with view.pin() as pinned:
                service = LiveAnalytics(view, pinned)
                for code in sorted(set(CAPABILITIES) - {"I2"}):
                    with self.subTest(code=code):
                        path = CAPABILITY_PATH + code
                        expected = json.loads(next(folder.glob("AQ*." + code + ".json")).read_bytes())
                        if code == "I1":
                            data = service.get(path)["result"]
                            metrics = {k: data[k] for k in ("silver", "retained", "events")}
                            metrics.update(**data["labels"], duplicate=data["duplicates"],
                                           pending_review=data["pending"], linked_articles=data["linked"])
                            self.assertEqual({r["stage"]: r["count"] for r in expected[5:]}, metrics)
                            continue
                        if code == "A5":
                            expected = period_comparison(view.read_table("events"), PUBLISHED)
                            rows = [r for mode in ("elapsed", "complete")
                                    for r in service.get(path, mode=mode)["result"]]
                        elif code in ("B1", "B2"):
                            rows = [r for axis in ("reported", "occurred")
                                    for grain in ("day", "week", "month", "quarter", "year")
                                    for r in service.get(path, axis=axis, grain=grain, timezone="UTC")["result"]]
                        elif code == "H1":
                            rows = [service.get(path, **{k: case[k] for k in ("term", "fold", "offset", "limit")})
                                    ["result"][0] for case in expected]
                        elif code == "H2":
                            rows = view.execute_query("AQ6.H2", [case["params"] for case in expected])
                        elif code == "H3":
                            eid = expected[0]["event_id"]
                            detail = service.get(path, event_id=eid)["result"]
                            # Phase 6 hashed Python datetimes. HTTP uses ISO 8601.
                            for k, dtype in SCHEMAS["events"].items():
                                if dtype == UTC and detail["event"][k]:
                                    detail["event"][k] = datetime.fromisoformat(detail["event"][k])
                            for member in detail["members"]:
                                if member["published_at"]:
                                    member["published_at"] = datetime.fromisoformat(member["published_at"])
                            rows = [dict(event_id=eid, members=len(detail["members"]), detail_sha256=digest(detail))]
                        else:
                            rows = service.get(path)["result"]
                        self.assertTrue(compare(expected, rows), (code, len(expected), len(rows)))

    @requires_mongo
    def test_live_dashboard_contract(self):
        stamp = datetime(2026, 2, 14, 1, tzinfo=timezone.utc)
        mark = datetime(2026, 2, 15, tzinfo=timezone.utc)
        events = [dict(_id="e", first_published_at=stamp, last_published_at=stamp, article_count=2,
                       country="Vietnam", country_method="text_context", province="Hà Nội",
                       city="Hanoi", incident_date="2026-02-14", total_fatalities=0,
                       total_injuries=None, vehicles_involved=["car"])]
        articles = [dict(_id=key, source=key, language=key, title="Tai nạn", published_at=stamp,
                         extraction_payload={}) for key in ("vi", "en")]
        docs = dict(events=events, articles=articles,
                    links=[dict(_id="vi", event_id="e", decision="new_event"),
                           dict(_id="en", event_id="e", decision="matched")],
                    extracted=[dict(_id=k, source=k, language=k) for k in ("vi", "en")],
                    catalog=[dict(_id=k, source=k, language=k, pub_date=stamp,
                                  accident_label="accident", is_duplicate=False) for k in ("vi", "en")])
        with seeded(docs, mark) as view:
            with view.pin() as pinned:
                service = LiveAnalytics(view, pinned)
                params = {"H1": {"term": "tai nan", "fold": True},
                          "H2": {"country": "Vietnam", "language": "en", "vehicle": "car"},
                          "H3": {"event_id": "e"}}
                observed = {}
                self.assertEqual(set(CAPABILITIES), set(
                    "A1 A2 A3 A4 A5 B1 B2 B4 B6 C1 C2 C3 C4 C5 E2 E4 F1 F2 F3 F4 G1 G2 G3 H1 H2 H3 I1 I2".split()))
                for code in sorted(set(CAPABILITIES) - {"I2"}):
                    with self.subTest(code=code):
                        result = service.get(CAPABILITY_PATH + code, **params.get(code, {}))
                        json.dumps(result, default=_json_value, allow_nan=False)
                        self.assertEqual(result["revision"], 1)
                        self.assertEqual(result["capability"], code)
                        self.assertTrue(result["limitations"])
                        observed[code] = result["result"]
                self.assertEqual(observed["A1"][0]["events"], 1)
                self.assertEqual(observed["A2"][0]["total"], 0)
                self.assertIsNone(observed["A3"][0]["total"])
                self.assertEqual(sum(r["events"] for r in observed["B6"]), 1)
                self.assertEqual(observed["C1"][0]["iso"], "VNM")
                self.assertEqual(observed["C4"][0]["mapped"], 1)
                self.assertEqual(observed["F3"][0]["sources"], 2)
                self.assertEqual({r["layer"] for r in observed["G1"]}, {"Gold", "Silver"})
                self.assertEqual(observed["H1"][0]["articles"], 2)
                self.assertEqual(observed["H2"][0]["event_id"], "e")
                self.assertEqual(len(observed["H3"]["members"]), 2)
                with self.assertRaises(KeyError):
                    service.get(CAPABILITY_PATH + "B3")
                with self.assertRaises(ValueError):
                    service.get(CAPABILITY_PATH + "A1", term="x")

    def test_bronze_capture_dates_are_not_publication_dates(self):
        row = dict(link="https://example.org/1", pub_date="2026-01-01T15:00:00Z",
                   crawled_at="2026-01-01T17:00:00Z")
        medallion = SimpleNamespace(
            manifests=lambda layer: [("bronze/2026-01-01/file", {"observation": "rss/a"})],
            rows=lambda manifest: [row, row, {"link": "https://example.org/2"}])
        payload = capture_metrics(medallion)
        self.assertIsNone(payload["revision"])
        self.assertEqual(payload["known_records"], 2)
        self.assertEqual(payload["total_records"], 3)
        indexed = {r["metric"]: r for r in payload["result"]}
        self.assertEqual(indexed["capture_1d"]["key"], "2026-01-02")
        self.assertEqual(indexed["valid_lag"]["p95_hours"], 2)
        self.assertEqual(indexed["unique_urls_by_domain"]["count"], 2)
        self.assertEqual(indexed["first_seen_urls"]["count"], 1)
