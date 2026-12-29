"""Compare isolated Phase 7 proposals with a persistent A2 reference at every step."""

from pathlib import Path
from hashlib import sha256
import json
from unittest import TestCase
from uuid import uuid5

import polars as pl

from news_platform.matching.snapshot import EVENT_NAMESPACE
from news_platform.matching.kernel import TABLES, propose_gold, public


def silver(key, hour, **changes):
    # Prepared Silver isolates L2. Upstream L1 and extraction are tested in check_parity.
    row = dict(
        article_key=key,
        source="tuoitre",
        link=f"https://phase7.invalid/{key}",
        title="Xe tải va chạm xe máy tại Hà Nội",
        description="Tai nạn ở quận Cầu Giấy.",
        pub_date=f"2026-11-04T{hour:02}:00:00+00:00",
        province="Hà Nội",
        district="Cầu Giấy",
        vehicles=["xe tải", "xe máy"],
        fatalities=2,
        review_reasons=[],
        accident_label="accident",
        is_duplicate=False,
        duplicate_status="unchecked",
    )
    return dict(row, **changes)


def event(key):
    return str(uuid5(EVENT_NAMESPACE, key))


class LineageParityTests(TestCase):
    def setUp(self):
        self.reference = json.loads(Path(__file__).with_name("lineage_reference.json").read_bytes())
        self.docs = {name: {} for name in TABLES}
        self.revision = 0

    def snapshot(self):
        return self.revision, {name: list(rows.values()) for name, rows in self.docs.items()}

    def advance(self, rows, expected, reviews=(), *, batch=False, revisit=False):
        frame = pl.DataFrame(rows, infer_schema_length=None)
        hours = 72 if batch else 4
        settings = {"semantic_model": None}
        _, snapshot = self.snapshot()
        upserts, deletes = propose_gold(
            snapshot, frame, hours, settings=settings, reconcile=batch, revisit=revisit
        )
        self.revision += 1
        for name, docs in self.docs.items():
            for identity in deletes[name]:
                del docs[identity]
            for row in upserts[name]:
                docs[row["_id"]] = dict(row, revision=self.revision)
        # Compare every public reference column, excluding volatile clocks.
        observed = {}
        for name, docs in self.docs.items():
            if docs:
                columns = self.reference["columns"][name]
                values = [{c: public(docs[key])[c] for c in columns} for key in sorted(docs)]
                observed[name] = sha256(json.dumps(values, sort_keys=True).encode()).hexdigest()
        self.assertEqual(observed, self.reference["cases"][self._testMethodName][self.revision - 1])
        self.assertEqual({k: v["event_id"] for k, v in self.docs["links"].items()}, expected)
        self.assertEqual(set(self.docs["reviews"]), set(reviews))
        self.assertEqual(set(self.docs["articles"]), set(expected) | set(reviews))
        self.assertEqual(set(self.docs["events"]), set(expected.values()))
        for identity, row in self.docs["events"].items():
            self.assertEqual(identity, event(row["anchor_article_key"]))
            self.assertEqual(row["article_count"], list(expected.values()).count(identity))
        return upserts, deletes

    def test_merge_split_manual_correction_and_replay(self):
        a, b = silver("a", 6), silver("b", 12)
        joined = {"a": event("a"), "b": event("a")}
        separate = {"a": event("a"), "b": event("b")}
        self.advance([a], {"a": event("a")})
        self.advance([b], separate)
        a, b = [dict(row, duplicate_status="unique") for row in (a, b)]
        _, removed = self.advance([a, b], joined, batch=True)
        self.assertEqual(removed["events"], [event("b")])
        changed = dict(b, district="Ba Đình")
        self.advance([changed], separate, batch=True)
        self.advance([b], joined, batch=True)
        upserts, deletes = self.advance([a, b], joined, batch=True)
        self.assertFalse(any(upserts.values()) or any(deletes.values()))

    def test_review_to_link_and_back_then_reanchor(self):
        a, b = silver("a", 6), silver("b", 7)
        ambiguous = dict(b, review_reasons=["multiple_events_in_article"])
        single = {"a": event("a")}
        joined = dict(single, b=event("a"))
        self.advance([a, ambiguous], single, ["b"])
        _, removed = self.advance([b], joined, batch=True)
        self.assertEqual(removed["reviews"], ["b"])
        _, removed = self.advance([ambiguous], single, ["b"], batch=True)
        self.assertEqual(removed["links"], ["b"])
        self.advance([b], joined, batch=True)
        _, removed = self.advance([dict(a, is_duplicate=True)], {"b": event("b")}, batch=True)
        self.assertEqual(removed["events"], [event("a")])
        self.assertEqual(removed["articles"], ["a"])

    def test_late_anchor_requires_revisiting_unchanged_next_day(self):
        a = silver("a", 23, duplicate_status="unique")
        b = silver("b", 1, pub_date="2026-11-05T01:00:00+00:00", duplicate_status="unique")
        self.advance([b], {"b": event("b")}, batch=True)
        self.advance([a], {"a": event("a"), "b": event("b")}, batch=True)
        _, removed = self.advance([b], {"a": event("a"), "b": event("a")}, batch=True, revisit=True)
        self.assertEqual(removed["events"], [event("b")])
