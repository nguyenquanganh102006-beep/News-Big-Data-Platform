"""Read-only Mongo substitute plus real A2 decisions for scoped matching."""

from types import SimpleNamespace
from unittest import TestCase

import polars as pl

from news_platform.matching.kernel import propose_gold, public
from news_platform.database.gold import RevisionConflict, TABLES
from news_platform.database.scoped import no_match_needed, stream_snapshot
from tests.integration.test_lineage import silver


class Collection(list):
    def find(self, query, *, session):
        if session != "snapshot":
            raise AssertionError("Read outside the transaction")
        for row in self:
            for field, target in query.items():
                value = row.get(field)
                if isinstance(target, dict):
                    if "$in" in target:
                        valid = value in target["$in"]
                    elif "$ne" in target:
                        valid = value != target["$ne"]
                    else:
                        valid = target["$gte"] <= value <= target["$lte"]
                else:
                    valid = value == target
                if not valid:
                    break
            else:
                yield row

    def find_one(self, *args, **kwargs):
        return next(self.find(*args, **kwargs), None)


class Database(SimpleNamespace):
    def __getitem__(self, key):
        return getattr(self, key)


def prepared(*rows, previous=None):
    return SimpleNamespace(silver=pl.DataFrame(rows) if rows else None, previous=previous)


class ScopeTests(TestCase):
    def setUp(self):
        self.db = Database(
            head=Collection([{"_id": "gold", "revision": 9}]),
            **{name: Collection() for name in TABLES},
        )
        self.store = SimpleNamespace(db=self.db, _transaction=lambda fn: fn("snapshot"))

    def event(self, key, stamp, province="Hà Nội"):
        self.db.events.append(
            dict(
                _id=key,
                anchor_article_key=key,
                article_count=1,
                province=province,
                anchor_published_at=stamp,
            )
        )
        self.db.links.append(dict(_id=key, event_id=key))
        self.db.articles.append(dict(_id=key, published_at=stamp))

    def test_bounds_past_only_and_complete_membership(self):
        self.event("early", "2026-11-04T05:59:59.999999+00:00")
        self.event("lower", "2026-11-04T06:00:00+00:00")
        self.event("upper", "2026-11-04T10:00:00+00:00")
        self.event("future", "2026-11-04T10:00:00.000001+00:00")
        self.event("elsewhere", "2026-11-04T09:00:00+00:00", province="Đà Nẵng")
        self.db.events[1]["article_count"] = 2
        self.db.links.append(dict(_id="member", event_id="lower"))
        self.db.articles.append(dict(_id="member", published_at="2026-11-05T12:00:00+00:00"))
        item = prepared(silver("new", 10))
        revision, rows = stream_snapshot(self.store, "new", item)
        self.assertEqual(revision, 9)
        self.assertEqual({r["_id"] for r in rows["events"]}, {"lower", "upper"})
        self.assertEqual({r["_id"] for r in rows["articles"]}, {"lower", "upper", "member"})
        self.db.articles.pop()
        with self.assertRaisesRegex(ValueError, "Missing event member"):
            stream_snapshot(self.store, "new", item)
        self.db.links.pop()
        with self.assertRaisesRegex(ValueError, "Incomplete event membership"):
            stream_snapshot(self.store, "new", item)

    def test_international_null_province(self):
        self.event("us", "2026-11-04T08:00:00+00:00", province=None)
        item = prepared(
            silver(
                "new",
                10,
                province=None,
                country="United States",
                region="Pennsylvania",
                city="Philadelphia",
                language="en",
            )
        )
        _, rows = stream_snapshot(self.store, "new", item)
        self.assertEqual(rows["events"], self.db.events)

    def test_stale_prefetch_wrong_key_and_multiple_rows(self):
        self.db.catalog.append(dict(_id="a", revision=3))
        with self.assertRaises(RevisionConflict):
            stream_snapshot(self.store, "a", prepared(silver("a", 8)))
        for item in (prepared(silver("b", 8)), prepared(silver("a", 8), silver("b", 9))):
            with self.assertRaises(ValueError):
                stream_snapshot(self.store, "a", item)

    def test_ordinary_fast_path_and_demoted_anchor_fallback(self):
        self.event("anchor", "2026-11-04T01:00:00+00:00")
        self.db.reviews.append(dict(_id="waiting"))
        self.db.articles.append(dict(_id="waiting"))
        for key in ("new", "anchor", "waiting"):
            item = prepared(silver(key, 12, accident_label="not_accident"))
            _, rows = stream_snapshot(self.store, key, item)
            self.assertEqual(no_match_needed(rows, item), key == "new")
            self.assertEqual(len(rows["articles"]), 0 if key == "new" else 2)
            self.assertEqual(len(rows["reviews"]), 0 if key == "new" else 1)

    def test_ambiguous_accident_still_requires_review(self):
        self.event("unrelated", "2026-11-04T08:00:00+00:00")
        item = prepared(silver("new", 9, review_reasons=["multiple_events_in_article"]))
        _, rows = stream_snapshot(self.store, "new", item)
        self.assertFalse(no_match_needed(rows, item))
        self.assertFalse(rows["events"])
        changes, deletes = propose_gold(rows, item.silver, 4, settings={"semantic_model": None})
        self.assertEqual([row["_id"] for row in changes["reviews"]], ["new"])
        self.assertFalse(any(deletes.values()))

    def test_full_and_scoped_a2_produce_same_mutations(self):
        settings = {"semantic_model": None}
        full, _ = propose_gold(
            {},
            prepared(silver("old", 1), silver("a", 6), silver("b", 7)).silver,
            4,
            settings=settings,
        )
        for name, group in full.items():
            self.db[name].extend(group)
        item = prepared(silver("new", 9))
        _, scoped = stream_snapshot(self.store, "new", item)
        self.assertLess(len(scoped["articles"]), len(full["articles"]))

        def compare(snapshot):
            changes, deletes = propose_gold(snapshot, item.silver, 4, settings=settings)
            return {
                name: {r["_id"]: public(r) for r in rows} for name, rows in changes.items()
            }, deletes

        self.assertEqual(compare(scoped), compare(full))
