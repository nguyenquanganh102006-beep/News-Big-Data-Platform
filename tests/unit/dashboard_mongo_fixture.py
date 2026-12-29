"""Render real matching proposals through a read-only Mongo-shaped test client."""

from contextlib import contextmanager, nullcontext
from pathlib import Path
from unittest.mock import patch

import polars as pl
from streamlit.testing.v1 import AppTest

from news_platform.dashboard import merged
from news_platform.matching.kernel import propose_gold


def row(key, **changes):
    return (
        dict(
            article_key=key,
            source="test",
            link=f"https://example.com/{key}",
            title="Xe tải va chạm xe máy tại Hà Nội",
            description="Tai nạn ở quận Cầu Giấy.",
            pub_date="2026-11-04T12:00:00+07:00",
            province="Hà Nội",
            country="Vietnam",
            region="Hà Nội",
            language="vi",
            district="Cầu Giấy",
            ward=None,
            vehicles=["xe tải", "xe máy"],
            fatalities=2,
            injuries=None,
            review_reasons=[],
        )
        | changes
    )


def gold(*rows):
    frame = pl.DataFrame([{"accident_label": "accident", "is_duplicate": False, **r} for r in rows])
    return propose_gold({}, frame, 72, settings={"semantic_model": None})[0]


class Collection:
    def __init__(self, documents):
        self.documents = documents

    def find(self, query, projection, *, session):
        for doc in self.documents:
            if "revision" in query and doc.get("revision") not in query["revision"]["$in"]:
                continue
            yield {k: v for k, v in doc.items() if projection.get(k, k == "_id")}


class Database:
    def __init__(self, canonical, combined):
        heads = []
        self.client = self
        self.collections = {}
        for key, prefix, state in (("gold", "", canonical), ("merged", "merged_", combined)):
            if state is not None:
                heads.append({"_id": key, "revision": 1})
                self.collections.update({prefix + k: Collection(v) for k, v in state.items()})
        self.head = Collection(heads)
        self.revisions = Collection([{"_id": 1, "source": "stream"}])
        self.events = Collection(
            [dict(row, revision=1) for row in (canonical or {}).get("events", [])]
        )

    def __getitem__(self, name):
        return self.collections[name]

    def start_session(self, *, snapshot):
        assert snapshot
        return nullcontext(object())


@contextmanager
def publication(canonical, combined=None):
    merged.snapshot.clear()
    merged.provisional_today.clear()
    with patch.object(merged, "database", return_value=Database(canonical, combined)):
        try:
            yield
        finally:
            merged.snapshot.clear()
            merged.provisional_today.clear()


def dashboard():
    return AppTest.from_file(
        str(Path("src/news_platform/dashboard/app.py").resolve()), default_timeout=60
    )
