import json
import unittest
from unittest.mock import MagicMock

import polars as pl

from news_platform.dashboard import merged
from news_platform.dashboard.data import review_category
from news_platform.dashboard.accidents import filter_events, event_metrics
from news_platform.matching.kernel import _enrich
from scripts.maintenance.audit_bilingual_identity import audit_decisions
from scripts.maintenance.evaluate_geography import english_reports
from tests.unit.dashboard_mongo_fixture import dashboard, gold, publication


def selected_value(evidence, field):
    event = {"event_id": "e", "aggregation_evidence": json.dumps(evidence)}
    _enrich({"articles": {}, "links": {}, "events": {"e": event}})
    return event[field]


def record(key, **changes):
    row = dict(
        article_key=key,
        source="test",
        link="https://example.com/" + key,
        title="Two injured in crash on Main Street",
        description="Two people injured in Springfield, Illinois.",
        pub_date="2026-09-01T12:00:00Z",
        province=None,
        country="United States",
        region="Illinois",
        city="Springfield",
        road="Main Street",
        language="en",
        incident_date="2026-09-01",
        vehicles=["ô tô"],
        fatalities=None,
        injuries=2,
        accident_label="accident",
        review_reasons=[],
    )
    row.update(changes)
    return row


class BilingualPublicationTests(unittest.TestCase):
    def test_geography_trial_uses_a_single_revision_of_confirmed_reports(self):
        db = MagicMock()
        db.head.find_one.return_value = {"revision": 9}
        db.extracted.find.return_value = [record("a")]
        self.assertEqual(english_reports(db), (9, [record("a")]))
        self.assertEqual(
            db.extracted.find.call_args.args[0],
            {"language": "en", "accident_label": "accident", "is_duplicate": False},
        )
        self.assertIs(
            db.head.find_one.call_args.kwargs["session"],
            db.extracted.find.call_args.kwargs["session"],
        )

    def test_offline_audit_exports_review_evidence_for_both_modes(self):
        frame = pl.DataFrame([record("a"), record("b", accident_label="uncertain")])
        for streaming in (False, True):
            counts, decisions = audit_decisions(frame, 72, None, streaming=streaming)
            self.assertEqual(counts, {"new_event": 1, "matched": 0, "needs_review": 1})
            self.assertEqual(decisions["a"]["members"], ["a"])
            self.assertIn("upstream_scope_uncertain", decisions["b"]["details"]["reasons"])

    def build(self):
        return gold(
            record("a"),
            record(
                "b",
                country=None,
                region=None,
                city=None,
                review_reasons=["upstream_scope_uncertain"],
            ),
        )

    def test_selected_geography_never_invents_unknown_or_conflicting_values(self):
        self.assertIsNone(selected_value({}, "country"))
        self.assertIsNone(
            selected_value({"country": [{"value": "Canada", "selected": False}]}, "country")
        )
        self.assertEqual(
            selected_value({"country": [{"value": "India", "selected": True}]}, "country"), "India"
        )
        self.assertIsNone(
            selected_value(
                {
                    "country": [
                        {"value": "India", "selected": True},
                        {"value": "Canada", "selected": True},
                    ]
                },
                "country",
            )
        )

    def test_gold_reader_exposes_foreign_geography_and_preserves_null_casualties(self):
        with publication(self.build()):
            snapshot = merged.snapshot(merged.revisions(), "Canonical")
            events = snapshot["events"]
            self.assertEqual(len(events), 1)
            self.assertEqual(events["country"].iloc[0], "United States")
            self.assertIn("Illinois", events["area_label"].iloc[0])
            self.assertEqual(events["languages"].iloc[0], "en")
            self.assertTrue(events["province"].isna().all())
            self.assertEqual(event_metrics(events)["events"], 1)
            self.assertEqual(
                len(filter_events(events, countries=["United States"], languages=["en"])), 1
            )
            self.assertTrue(filter_events(events, languages=["vi"]).empty)
            self.assertEqual(snapshot["reviews"]["review_category"].iloc[0], "uncertain_scope")
            self.assertEqual(event_metrics(events)["total_fatalities_known"], 0)

    def test_scope_and_matching_review_categories_remain_separate(self):
        self.assertEqual(review_category(float("nan")), "matching")
        self.assertEqual(review_category("upstream_scope_uncertain"), "uncertain_scope")
        self.assertEqual(review_category('["country_missing"]'), "matching")
        self.assertEqual(review_category('["upstream_scope_uncertain"]'), "uncertain_scope")
        self.assertEqual(review_category('["upstream_scope_excluded"]'), "outside_scope")

    def test_unpublished_merged_snapshot_cannot_replace_canonical(self):
        with publication(self.build()):
            heads = merged.revisions()
            with self.assertRaises(RuntimeError):
                merged.snapshot(heads, "Merged")
            self.assertEqual(merged.revisions(), heads)
            self.assertEqual(len(merged.snapshot(heads, "Canonical")["events"]), 1)

    def test_international_dashboard_renders_all_history_and_scope_review(self):
        with publication(self.build()):
            app = dashboard().run()
            self.assertFalse(app.exception)
            totals = [m.value for m in app.metric if m.label == "Vụ tai nạn đã ghi nhận"]
            self.assertEqual(totals, ["1", "0"])  # All days, then today.
            self.assertEqual(next(m.value for m in app.metric if m.label == "Quốc gia"), "1")
            self.assertEqual(next(m.value for m in app.metric if m.label == "Tỉnh / bang"), "1")
            self.assertTrue(any(v.label == "Quốc gia" for v in app.multiselect))
            language = next(v for v in app.multiselect if v.label == "Ngôn ngữ nguồn tin")
            language.set_value(["vi"]).run()
            self.assertFalse(app.exception)
            self.assertEqual(app.metric[0].value, "0")
