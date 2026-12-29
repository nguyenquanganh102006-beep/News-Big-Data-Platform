import json
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

import polars as pl

from news_platform.common.local_orc import read_frame
from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article
from news_platform.matching.run import run_events
from news_platform.matching.snapshot import SnapshotRepository

SCHEMA = {
    "article_key": pl.String,
    "source": pl.String,
    "link": pl.String,
    "title": pl.String,
    "description": pl.String,
    "pub_date": pl.String,
    "province": pl.String,
    "district": pl.String,
    "ward": pl.String,
    "vehicles": pl.List(pl.String),
    "fatalities": pl.Int64,
    "injuries": pl.Int64,
    "review_reasons": pl.List(pl.String),
}


def row(key, source="test", **changes):
    result = {
        "article_key": key,
        "source": source,
        "link": f"https://example.com/{key}",
        "title": "Xe tải va chạm xe máy tại Hà Nội",
        "description": "Tai nạn ở quận Cầu Giấy.",
        "pub_date": "2026-11-04T12:00:00+07:00",
        "province": "Hà Nội",
        "district": "Cầu Giấy",
        "ward": None,
        "vehicles": ["xe tải", "xe máy"],
        "fatalities": 2,
        "injuries": None,
        "review_reasons": [],
    }
    result.update(changes)
    return result


class EventDatabaseTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.repo = SnapshotRepository({})
        self.exports = self.root / "exports"

    def inputs(self, rows_by_source):
        paths = {}
        for source, rows in rows_by_source.items():
            paths[source] = self.root / f"{source}.parquet"
            pl.DataFrame(rows, schema=SCHEMA).write_parquet(paths[source])
        return paths

    def run_import(self, paths):
        with redirect_stdout(StringIO()):
            return run_events(
                paths,
                repository=self.repo,
                export_dir=self.exports,
                config=MatchConfig(semantic_model=None),
            )

    def rows(self, collection, *fields, **where):
        return [
            tuple(row[col] for col in fields)
            for _, row in sorted(collection.items())
            if all(row[col] == value for col, value in where.items())
        ]

    def test_same_event_cross_source_has_two_articles_not_double_casualties(self):
        paths = self.inputs({"one": [row("a", "one")], "two": [row("b", "two")]})
        before = {p: p.read_bytes() for p in paths.values()}
        stats = self.run_import(paths)
        self.assertEqual((stats["new_event"], stats["matched"]), (1, 1))
        self.assertEqual(
            self.rows(
                self.repo.events,
                "article_count",
                "total_fatalities",
                "total_injuries",
                "time_occurred",
            ),
            [(2, 2, None, None)],
        )
        urls = read_frame(self.exports / "accident_events.orc")["list_article_urls"][0]
        self.assertEqual(len(urls), 2)
        self.assertEqual({p: p.read_bytes() for p in paths.values()}, before)
        exported = read_frame(self.exports / "articles.orc")
        self.assertEqual(exported["event_id"].n_unique(), 1)
        self.assertEqual(exported.height, 2)

    def test_repeat_preserves_ids_counts_and_pending_reviews(self):
        paths = self.inputs({"test": [row("a"), row("b", province=None), row(None, province=None)]})
        first = self.run_import(paths)
        ids = self.rows(self.repo.events, "event_id")
        second = self.run_import(paths)
        self.assertEqual(first["database"], second["database"])
        self.assertEqual(second["already_processed"], 1)
        self.assertEqual(ids, self.rows(self.repo.events, "event_id"))
        self.assertEqual([(len(self.repo.reviews),)], [(2,)])
        self.assertEqual([(len(self.repo.articles),)], [(2,)])

    def test_casualty_conflict_keeps_null_and_both_sources(self):
        self.run_import(self.inputs({"test": [row("a"), row("b", fatalities=3)]}))
        count, reasons, evidence = self.rows(
            self.repo.events, "total_fatalities", "review_reasons", "aggregation_evidence"
        )[0]
        self.assertIsNone(count)
        self.assertIn("conflicting_fatalities", json.loads(reasons))
        self.assertEqual(len(json.loads(evidence)["fatalities"]), 2)

    def test_missing_count_is_not_zero_but_explicit_zero_is_retained(self):
        self.run_import(self.inputs({"test": [row("a", fatalities=0), row("b", fatalities=None)]}))
        self.assertEqual(
            self.rows(self.repo.events, "total_fatalities", "total_injuries"), [(0, None)]
        )

    def test_upstream_casualty_conflict_is_not_hidden_by_other_report(self):
        self.run_import(
            self.inputs(
                {
                    "test": [
                        row("a"),
                        row("b", fatalities=None, review_reasons=["conflicting_fatalities"]),
                    ]
                }
            )
        )
        self.assertIsNone(self.rows(self.repo.events, "total_fatalities")[0][0])

    def test_only_explicit_store_publishes_under_snapshot_revision(self):
        paths = self.inputs({"test": [row("a")]})
        store = Mock()
        store.snapshot.return_value = (17, {})
        store.commit.return_value = 18
        result = run_events(paths, store=store, config=MatchConfig(semantic_model=None))
        self.assertEqual(result["revision"], 18)
        store.commit.assert_called_once()
        self.assertEqual(store.commit.call_args.args[1], 17)
        self.assertEqual(store.commit.call_args.kwargs, {"source": "batch"})
        self.assertEqual(store.commit.call_args.args[2]["articles"][0]["_id"], "a")
        self.assertFalse(self.exports.exists())
        store.snapshot.return_value = (18, store.commit.call_args.args[2])
        result = run_events(paths, store=store, config=MatchConfig(semantic_model=None))
        self.assertEqual(result["revision"], 18)
        store.commit.assert_called_once()

    def test_malformed_or_ambiguous_publish_rejected_before_store_access(self):
        paths = self.inputs({"test": [row(None)]})
        store = Mock()
        with self.assertRaisesRegex(ValueError, "article keys"):
            run_events(paths, store=store)
        with self.assertRaisesRegex(ValueError, "mutually exclusive"):
            run_events(paths, store=store, repository=self.repo)
        self.assertFalse(store.mock_calls)

    def test_empty_and_later_new_input_find_events_from_previous_runs(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        stats = self.run_import(self.inputs({"test": []}))
        self.assertEqual(stats["database"]["accident_events"], 1)
        stats = self.run_import(self.inputs({"test": [row("b")]}))
        self.assertEqual(stats["matched"], 1)
        self.assertEqual(stats["database"]["accident_events"], 1)

    def test_fixed_anchor_prevents_a_chain_of_reports_extending_window(self):
        self.run_import(
            self.inputs(
                {
                    "test": [
                        row("a", pub_date="2026-11-04T00:00:00Z"),
                        row("b", pub_date="2026-11-04T23:00:00Z"),
                        row("c", pub_date="2026-11-06T01:00:00Z"),
                    ]
                }
            )
        )
        self.assertEqual(
            sorted(self.rows(self.repo.events, "article_count")),
            [(1,), (2,)],
        )

    def test_export_failure_keeps_committed_database_and_retry_is_safe(self):
        paths = self.inputs({"test": [row("a")]})
        with patch("news_platform.matching.run._export", side_effect=OSError("export failed")):
            with self.assertRaisesRegex(OSError, "export failed"):
                self.run_import(paths)
        self.assertEqual([(len(self.repo.events),)], [(1,)])
        stats = self.run_import(paths)
        self.assertEqual(stats["already_processed"], 1)
        self.assertEqual(read_frame(self.exports / "accident_events.orc").height, 1)

    def test_different_locations_and_ambiguous_article(self):
        paths = self.inputs({"test": [row("a", ward="A"), row("b", ward="B"), row("c")]})
        stats = self.run_import(paths)
        self.assertEqual(stats["new_event"], 2)
        self.assertEqual(stats["needs_review"], 1)
        self.assertEqual(
            [(key,) for key in self.repo.articles.keys() - self.repo.links.keys()],
            [("c",)],
        )

    def test_changed_assigned_article_updates_event_without_creating_review_or_new_link(self):
        paths = self.inputs({"test": [row("a")]})
        self.run_import(paths)
        event_id = self.rows(self.repo.events, "event_id")[0][0]
        paths = self.inputs({"test": [row("a", fatalities=9)]})
        stats = self.run_import(paths)
        self.assertEqual(stats["updated_assigned"], 1)
        self.assertEqual(stats["changed_input"], 0)
        self.assertEqual(
            self.rows(self.repo.events, "event_id", "total_fatalities"), [(event_id, 9)]
        )
        self.assertEqual(self.rows(self.repo.articles, "fatalities"), [(9,)])
        self.assertEqual([(len(self.repo.reviews),)], [(0,)])
        self.assertEqual(json.loads(self.repo.articles["a"]["extraction_payload"])["fatalities"], 9)
        self.assertEqual([(len(self.repo.links),)], [(1,)])

    def test_updated_field_beats_old_reports_even_when_publication_time_is_unchanged(self):
        paths = self.inputs({"test": [row("a"), row("b")]})
        self.run_import(paths)
        event_id = self.rows(self.repo.events, "event_id")[0][0]
        paths = self.inputs({"test": [row("a", fatalities=3), row("b")]})
        self.run_import(paths)
        self.assertEqual(
            self.rows(self.repo.events, "event_id", "total_fatalities", "article_count"),
            [(event_id, 3, 2)],
        )
        self.assertEqual(self.rows(self.repo.articles, "fatalities"), [(3,), (2,)])
        replay = self.run_import(paths)
        self.assertEqual(replay["updated_assigned"], 0)
        self.assertEqual(replay["already_processed"], 2)

    def test_newer_article_supersedes_older_casualty_figure_without_summing(self):
        self.run_import(
            self.inputs(
                {"test": [row("a"), row("b", fatalities=3, pub_date="2026-11-04T13:00:00+07:00")]}
            )
        )
        self.assertEqual(self.rows(self.repo.events, "total_fatalities", "article_count"), [(3, 2)])

    def test_description_only_change_does_not_make_older_casualty_number_newer(self):
        self.run_import(
            self.inputs(
                {"test": [row("a"), row("b", fatalities=3, pub_date="2026-11-04T13:00:00+07:00")]}
            )
        )
        stats = self.run_import(
            self.inputs({"test": [row("a", description="Tin bổ sung về xử lý giao thông.")]})
        )
        self.assertEqual(stats["updated_assigned"], 1)
        self.assertEqual(self.rows(self.repo.events, "total_fatalities"), [(3,)])

    def test_missing_fields_do_not_erase_known_values_but_explicit_zero_replaces_them(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        self.run_import(
            self.inputs({"test": [row("a", fatalities=None, province=None, pub_date=None)]})
        )
        self.assertEqual(
            self.rows(self.repo.events, "total_fatalities", "province"), [(2, "Hà Nội")]
        )
        self.run_import(self.inputs({"test": [row("a", fatalities=0)]}))
        self.assertEqual(self.rows(self.repo.events, "total_fatalities"), [(0,)])

    def test_event_location_correction_is_visible_to_new_articles_in_same_batch(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        event_id = self.rows(self.repo.events, "event_id")[0][0]
        paths = self.inputs(
            {
                "test": [
                    row(
                        "b",
                        province="Nghệ An",
                        district="Vinh",
                        pub_date="2026-11-04T11:30:00+07:00",
                    ),
                    row("a", province="Nghệ An", district="Vinh"),
                ]
            }
        )
        stats = self.run_import(paths)
        self.assertEqual((stats["updated_assigned"], stats["matched"]), (1, 1))
        self.assertEqual(
            self.rows(self.repo.events, "event_id", "province", "article_count"),
            [(event_id, "Nghệ An", 2)],
        )
        self.assertIn("Nghệ An", self.rows(self.repo.events, "location_full")[0][0])

    def test_reloaded_snapshot_rebuilds_location_index_on_update(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        self.repo = SnapshotRepository(
            {name: list(rows.values()) for name, rows in self.repo.rows.items()}
        )
        stats = self.run_import(
            self.inputs({"test": [row("a", province="Nghệ An", district="Vinh")]})
        )
        self.assertEqual(stats["updated_assigned"], 1)
        self.assertEqual(self.rows(self.repo.events, "province"), [("Nghệ An",)])

    def test_assigned_update_rolls_back_if_event_refresh_fails(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        paths = self.inputs({"test": [row("a", fatalities=9)]})
        with patch.object(
            SnapshotRepository, "refresh_event", side_effect=RuntimeError("refresh failed")
        ):
            with self.assertRaisesRegex(RuntimeError, "refresh failed"):
                self.run_import(paths)
        self.assertEqual(self.rows(self.repo.articles, "fatalities"), [(2,)])
        self.assertEqual(self.rows(self.repo.events, "total_fatalities"), [(2,)])

    def test_legacy_changed_input_review_is_closed_when_assigned_update_is_applied(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        updated = row("a", fatalities=4)
        self.repo.reviews["a"] = {"article_key": "a", "status": "pending"}
        stats = self.run_import(self.inputs({"test": [updated]}))
        self.assertEqual(stats["database"]["pending_reviews"], 0)
        self.assertFalse(self.repo.reviews)

    def test_legacy_review_is_closed_if_current_silver_is_already_applied(self):
        paths = self.inputs({"test": [row("a")]})
        self.run_import(paths)
        self.repo.reviews["a"] = {"article_key": "a", "status": "pending"}
        stats = self.run_import(paths)
        self.assertEqual(stats["already_processed"], 1)
        self.assertEqual(stats["updated_assigned"], 0)
        self.assertEqual(stats["database"]["pending_reviews"], 0)

    def test_enriched_unassigned_article_matches_existing_event_and_resolves_old_reviews(self):
        self.run_import(self.inputs({"test": [row("a"), row("b", province=None)]}))
        event_id = self.rows(self.repo.events, "event_id")[0][0]
        updated = row("b")
        paths = self.inputs({"test": [row("a"), updated]})
        stats = self.run_import(paths)
        self.assertEqual(
            (stats["already_processed"], stats["updated_unassigned"], stats["matched"]), (1, 1, 1)
        )
        self.assertEqual(stats["changed_input"], 0)
        self.assertEqual(self.rows(self.repo.events, "article_count"), [(2,)])
        self.assertEqual(self.rows(self.repo.links, "event_id", article_key="b"), [(event_id,)])
        self.assertEqual(self.rows(self.repo.articles, "province", article_key="b"), [("Hà Nội",)])
        self.assertFalse(self.repo.reviews)
        count = [(len(self.repo.reviews),)]
        replay = self.run_import(paths)
        self.assertEqual(replay["already_processed"], 2)
        self.assertEqual(replay["updated_unassigned"], 0)
        self.assertEqual([(len(self.repo.reviews),)], count)

    def test_enriched_unassigned_article_can_create_new_event_without_changing_old_one(self):
        missing = row("b", province=None, title="Xe tải va chạm xe máy tại Nghệ An")
        self.run_import(self.inputs({"test": [row("a"), missing]}))
        before = self.rows(
            self.repo.events, "event_id", "anchor_article_key", "article_count", "total_fatalities"
        )
        stats = self.run_import(
            self.inputs({"test": [row("a"), {**missing, "province": "Nghệ An"}]})
        )
        self.assertEqual((stats["updated_unassigned"], stats["new_event"]), (1, 1))
        self.assertEqual(stats["database"]["accident_events"], 2)
        self.assertEqual(stats["database"]["pending_reviews"], 0)
        self.assertEqual(
            self.rows(
                self.repo.events,
                "event_id",
                "anchor_article_key",
                "article_count",
                "total_fatalities",
                anchor_article_key="a",
            ),
            before,
        )

    def test_enriched_but_still_incomplete_article_keeps_only_current_reason_pending(self):
        self.run_import(self.inputs({"test": [row("b", province=None)]}))
        paths = self.inputs({"test": [row("b", review_reasons=["missing_incident_details"])]})
        stats = self.run_import(paths)
        self.assertEqual((stats["updated_unassigned"], stats["needs_review"]), (1, 1))
        self.assertEqual(stats["database"]["pending_reviews"], 1)
        self.assertEqual(self.rows(self.repo.articles, "province"), [("Hà Nội",)])
        self.assertEqual(
            self.rows(self.repo.reviews, "reasons", status="pending"),
            [(json.dumps(["missing_incident_details"]),)],
        )
        self.assertEqual(self.run_import(paths)["database"], stats["database"])
        self.assertEqual(len(self.repo.reviews), 1)

    def test_failure_after_enrichment_rolls_back_article_update_and_review_resolution(self):
        self.run_import(self.inputs({"test": [row("a"), row("b", province=None)]}))
        before = self.rows(self.repo.articles, "article_key", "province", "input_fingerprint")
        paths = self.inputs({"test": [row("a"), row("b")]})
        with patch.object(
            SnapshotRepository, "save_assignment", side_effect=RuntimeError("write failed")
        ):
            with self.assertRaisesRegex(RuntimeError, "write failed"):
                self.run_import(paths)
        self.assertEqual(
            self.rows(self.repo.articles, "article_key", "province", "input_fingerprint"),
            before,
        )
        self.assertEqual(self.rows(self.repo.reviews, "status"), [("pending",)])
        self.assertEqual([(len(self.repo.links),)], [(1,)])

    def test_repository_refuses_updating_already_assigned_article(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        with self.assertRaisesRegex(ValueError, "duplicate article"):
            self.repo.insert_article(prepare_article(row("a", fatalities=9)))
        self.assertEqual(self.rows(self.repo.articles, "fatalities"), [(2,)])

    def test_empty_silver_creates_queryable_empty_database_and_exports(self):
        stats = self.run_import(self.inputs({"test": []}))
        self.assertEqual(stats["input"], 0)
        self.assertEqual(stats["database"]["accident_events"], 0)
        frame = read_frame(self.exports / "accident_events.orc")
        self.assertEqual(frame.height, 0)
        self.assertIn("list_article_urls", frame.columns)

    def test_missing_input_or_bad_schema_stops_before_creating_database(self):
        good = self.inputs({"test": [row("a")]})
        with self.assertRaises(FileNotFoundError):
            self.run_import({**good, "missing": self.root / "missing.parquet"})
        self.assertFalse(self.exports.exists())
        pl.DataFrame({"title": ["test"]}).write_parquet(good["test"])
        with self.assertRaises(ValueError):
            self.run_import(good)
        self.assertFalse(self.exports.exists())

    def test_conflicting_input_keys_are_not_silently_deduplicated(self):
        paths = self.inputs({"test": [row("a"), row("a", fatalities=9)]})
        with self.assertRaisesRegex(ValueError, "Conflicting Silver"):
            self.run_import(paths)
        self.assertFalse(self.exports.exists())

    def test_failure_rolls_back_articles_links_and_event_updates(self):
        self.run_import(self.inputs({"test": [row("a")]}))
        before = self.rows(self.repo.events, "event_id", "article_count", "total_fatalities")
        paths = self.inputs({"test": [row("a"), row("b"), row("c", district="Ba Đình")]})
        refresh = SnapshotRepository.refresh_event
        calls = []

        def fail_on_second(repository, *args):
            calls.append(1)
            if len(calls) == 2:
                raise RuntimeError("simulated disk error")
            return refresh(repository, *args)

        with patch.object(SnapshotRepository, "refresh_event", new=fail_on_second):
            with self.assertRaisesRegex(RuntimeError, "simulated disk error"):
                self.run_import(paths)
        self.assertEqual(
            self.rows(self.repo.events, "event_id", "article_count", "total_fatalities"),
            before,
        )
        self.assertEqual([(len(self.repo.articles),)], [(1,)])
        self.assertEqual([(len(self.repo.links),)], [(1,)])

    def test_invalid_assignment_cannot_create_orphan_link(self):
        article = prepare_article(row("a"))
        self.repo.insert_article(article)
        with self.assertRaisesRegex(ValueError, "Invalid event assignment"):
            self.repo.save_assignment(
                article, {"decision": "matched", "event_id": "missing"}, "matcher", "model"
            )
        self.assertFalse(self.repo.links)
