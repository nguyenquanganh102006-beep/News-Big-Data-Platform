from datetime import datetime, timedelta, timezone
from tempfile import TemporaryDirectory
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase, skipUnless

from phase7.analytics import LiveAnalytics, Projection, crawl_inventory, dashboard_params


TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


def event(identifier, fatalities=0):
    published = TIME - timedelta(seconds=1)
    return {"_id": identifier, "country": "VN", "total_fatalities": fatalities,
            "first_published_at": published, "last_published_at": published, "article_count": 1}


def change(revision, operation, upserts=None, deletes=None):
    return dict(_id=revision, operation_id=operation, committed_at=TIME,
                upserts=upserts or {}, deletes=deletes or {})


class ProjectionTests(TestCase):
    def test_live_crawl_inventory_uses_bronze_partitions(self):
        medallion = SimpleNamespace(manifests=lambda layer: [
            ("bronze/2026-01-01/a.manifest.json", {"rows": 3}),
            ("bronze/2026-01-01/b.manifest.json", {"rows": 2}),
            ("bronze/2026-01-02/c.manifest.json", {"rows": 1}),
        ])
        result = crawl_inventory(medallion)
        self.assertEqual(result["result"], [
            {"partition": "2026-01-01", "captures": 5},
            {"partition": "2026-01-02", "captures": 1},
        ])
        self.assertIsNone(result["revision"])

    def test_revision_replay_snapshot_and_rebuild(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "view.duckdb"
            view = Projection(path)
            view.rebuild(0, {"events": [event("e1")],
                             "articles": [{"_id": "a1", "title": "Crash", "source": "example"}],
                             "links": [{"_id": "a1", "event_id": "e1"}]}, TIME)
            commit = change(1, "correction", {"events": [event("e1", 2)]})
            self.assertTrue(view.apply_revision(commit))
            self.assertFalse(view.apply_revision(commit))
            with self.assertRaisesRegex(ValueError, "Conflicting"):
                view.apply_revision(change(1, "conflict"))
            with self.assertRaisesRegex(ValueError, "gap"):
                view.apply_revision(change(3, "skip"))
            self.assertEqual(view.read_table("events")["total_fatalities"].to_list(), [2])
            view.close()
            view = Projection(path)
            self.addCleanup(view.close)
            self.assertEqual(view.revision, 1)
            self.assertEqual(view.read_table("events")["total_fatalities"].to_list(), [2])
            with view.pin() as snapshot:
                payload = LiveAnalytics(view, snapshot).get("/analytics/overview", **dashboard_params("limit=10"))
                self.assertEqual(payload["dataset_version"], "gold:1")
                self.assertEqual(payload["result"]["events"], 1)
            view.apply_revision(change(2, "merge", {
                "events": [event("e2", 3)], "links": [{"_id": "a1", "event_id": "e2"}],
            }, {"events": ["e1"]}))
            with view._reader() as cursor:
                self.assertEqual(cursor.execute("SELECT p_member FROM gold.articles").fetchone(), ("e2",))
            view.rebuild(3, {}, TIME)
            self.assertEqual(view.revision, 3)
            self.assertEqual(view.read_table("events").height, 0)

    def test_established_reader_keeps_previous_revision(self):
        with TemporaryDirectory() as directory:
            view = Projection(Path(directory) / "view.duckdb")
            view.rebuild(0, {"events": [event("e1")]}, TIME)
            with view.pin() as snapshot:
                view.apply_revision(change(1, "injuries", {"events": [event("e1", 4)]}))
                self.assertEqual(snapshot.revision, 0)
                self.assertEqual(view.read_table("events")["total_fatalities"].to_list(), [0])
            self.assertEqual(view.read_table("events")["total_fatalities"].to_list(), [4])
            view.close()

    @skipUnless(Path("data_artifacts/phase6/datasets/S/manifest.json").exists(), "Phase 6 fixture unavailable")
    def test_aq8_replay_from_phase6_reference(self):
        from phase6.datasets import load
        from phase6.synchronization.changes import ChangeSet, key
        from phase6.v2.updates import ACTIONS, transitions
        from polars.testing import assert_frame_equal

        with TemporaryDirectory() as directory:
            path = Path(directory) / "fixture.duckdb"
            view = Projection(path, "512MiB")
            self.addCleanup(view.close)
            before = load("S")
            view.rebuild(0, {name: rows.to_dicts() for name, rows in before.items()}, TIME)
            observed = []
            for revision, (action, after) in enumerate(transitions(before), 1):
                delta = ChangeSet.between(before, after, revision, action)
                kwargs = dict(upserts={name: rows.to_dicts() for name, rows in delta.upserts.items()},
                              deletes=delta.deletes)
                view.apply_revision(change(revision, action, **kwargs))
                observed.append(action)
                for name, rows in after.items():
                    assert_frame_equal(view.read_table(name).sort(key(name)),
                                       rows.select(view.read_table(name).columns).sort(key(name)))
                before = after
            self.assertEqual(observed, list(ACTIONS))
