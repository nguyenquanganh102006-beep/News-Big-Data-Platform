"""Offline parity checks for history-only staging."""

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase

import duckdb

from news_platform.common.state import State
from news_platform.matching import kernel
from news_platform.storage.medallion import json_bytes
from scripts.backfill.history_fast import bulk_seed
from scripts.backfill.history_scratch import scratch_class
from tests.integration.test_stream import article, message


class HistoryFastTests(TestCase):
    def test_scratch_matches_updates_stale_observations_and_replay(self):
        items = [article(), article(title="Updated"), article(crawled_at="2026-06-14T09:01:00Z")]
        records = [
            SimpleNamespace(
                topic="bronze", partition=0, offset=i, value=json_bytes(message(row, i))
            )
            for i, row in enumerate(items)
        ]

        def run(state):
            try:
                stats = state.ingest(records), state.ingest(records)
                return stats, state.db.execute(
                    "SELECT payload, fingerprint FROM raw_articles ORDER BY article_key"
                ).fetchall()
            finally:
                state.db.close()

        with TemporaryDirectory() as folder:
            expected = run(State(Path(folder) / "test.duckdb"))
        fast = scratch_class(State)
        self.assertEqual(expected, run(fast("/tmp/fixture/articles.duckdb")))
        with self.assertRaises(RuntimeError):
            fast("/history/state.duckdb")

    def test_bulk_preserves_values_and_order(self):
        snapshot = {
            "articles": [
                dict(
                    article_key=str(i),
                    source="source",
                    title="Title",
                    description="",
                    vehicles=[],
                    flags={},
                    extraction_payload={"test": i},
                    input_fingerprint=str(i),
                    field_timestamps="{}",
                )
                for i in range(513)
            ]
        }

        # Compare business values, excluding database-generated insertion clocks.
        def read(path):
            with duckdb.connect(str(path), read_only=True) as db:
                return (
                    db.execute(
                        "SELECT * EXCLUDE(ingested_at) FROM canonical_articles ORDER BY rowid"
                    ).fetchall(),
                    db.execute(
                        "SELECT article_key, field_timestamps FROM canonical_article_updates ORDER BY rowid"
                    ).fetchall(),
                )

        with TemporaryDirectory() as folder:
            old, new = Path(folder) / "old.db", Path(folder) / "new.db"
            kernel._seed(old, snapshot)
            bulk_seed(kernel, new, snapshot)
            self.assertEqual(read(old), read(new))
