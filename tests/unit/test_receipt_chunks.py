from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest
from unittest.mock import patch

import duckdb
import polars as pl
from news_platform.common.projection import stream_projection
from news_platform.config import MatchConfig


class ReceiptChunkTests(unittest.TestCase):
    def test_matching_chunks_preserve_all_reviews_and_failed_rebuild_keeps_old_database(self):
        rows = [
            dict(
                article_key=f"key-{index}",
                source="test",
                link=f"https://example.com/{index}",
                title="Two injured in a road crash",
                description="A car crashed on the road.",
                pub_date="2026-09-01T12:00:00Z",
                language="en",
                country=None,
                province=None,
                region=None,
                city=None,
                accident_label="accident",
                review_reasons=[],
            )
            for index in range(205)
        ]
        catalog = pl.DataFrame(rows)
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "input.parquet"
            catalog.write_parquet(source)
            database = root / "stream.duckdb"
            config = MatchConfig(semantic_model=None)
            result = stream_projection({"test": source}, catalog, database, config)
            self.assertEqual(result["counts"]["pending_reviews"], 205)
            self.assertEqual(result["receipts"], 205)
            original = database.read_bytes()
            from news_platform.streaming.repository import ProvisionalRepository

            save = ProvisionalRepository.save_review
            calls = 0

            def fail_after_committed_chunk(repo, article, decision):
                nonlocal calls
                calls += 1
                if calls == 102:
                    raise RuntimeError("simulated failure after private checkpoint")
                return save(repo, article, decision)

            with patch.object(ProvisionalRepository, "save_review", fail_after_committed_chunk):
                with self.assertRaisesRegex(RuntimeError, "private checkpoint"):
                    stream_projection({"test": source}, catalog, database, config)
            self.assertEqual(database.read_bytes(), original)

    def test_multiple_chunks_and_remainder_are_published(self):
        catalog = pl.DataFrame(
            [
                dict(article_key=str(index), accident_label="not_accident", title=f"News {index}")
                for index in range(2305)
            ]
        )
        with TemporaryDirectory() as directory:
            database = Path(directory) / "stream.duckdb"
            result = stream_projection({}, catalog, database, MatchConfig(semantic_model=None))
            self.assertEqual(result["receipts"], 2305)
            with duckdb.connect(str(database), read_only=True) as db:
                self.assertEqual(
                    db.execute("SELECT count(*) FROM stream_receipts").fetchone()[0], 2305
                )
                raw = db.execute(
                    "SELECT raw_payload,status FROM stream_receipts WHERE article_key='2304'"
                ).fetchone()
                self.assertEqual(json.loads(raw[0])["title"], "News 2304")
                self.assertEqual(raw[1], "not_accident")


if __name__ == "__main__":
    unittest.main()
