from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb
import polars as pl

from news_platform.common.local_orc import read_frame, write_frame
from news_platform.preprocessing.historical import preprocess_historical_files
from news_platform.preprocessing.run import bronze_snapshots
from news_platform.streaming.repository import ProvisionalRepository
from news_platform.dashboard.publish import snapshot_streaming
from news_platform.config import MatchConfig
from news_platform.streaming.message import normalize_article
from news_platform.streaming.pipeline import ArticleProcessor
import json


class HistoricalBronzeTests(unittest.TestCase):
    def test_migrated_bronze_does_not_double_count_archived_copy(self):
        from news_platform.common.local_files import register_snapshot, write_snapshot

        with TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            frame = pl.DataFrame({"title": ["Tin tức"]})
            old = write_snapshot(frame, root / "20260101_000000", data)
            current = write_snapshot(frame, data / "20260101_000000", data)
            self.assertEqual(old.suffix, ".parquet")
            self.assertEqual(current.suffix, ".orc")
            files = {}
            register_snapshot(files, "dantri", old, "first")
            register_snapshot(files, "dantri", current, "second")
            self.assertEqual(list(files.values()), [(current, "second")])
            pl.DataFrame({"title": ["Different"]}).write_parquet(old)
            with self.assertRaisesRegex(ValueError, "Conflicting Bronze"):
                register_snapshot(files, "dantri", old, "third")

    def test_html_history_preserves_body_dates_and_is_idempotent(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            raw = root / "history_1_2.orc"
            output = root / "silver.orc"
            write_frame(
                pl.DataFrame(
                    [
                        {
                            "source": "dantri",
                            "title": "<b>Tin &amp; tin</b>",
                            "description": "<p>Nội dung mô tả</p>",
                            "content": "Nội dung toàn bài",
                            "link": "https://dantri.com.vn/test.htm",
                            "pub_date": "2026-01-02T03:00:00+07:00",
                        }
                    ]
                ),
                raw,
            )
            before = raw.read_bytes()
            with patch(
                "news_platform.preprocessing.historical.RSS_SOURCES",
                {"dantri": {"silver_save_path": output}},
            ):
                preprocess_historical_files("dantri", [raw])
                preprocess_historical_files("dantri", [raw])
            result = read_frame(output)
            self.assertEqual(result.height, 1)
            self.assertEqual(result["title"][0], "Tin & tin")
            self.assertEqual(result["content"][0], "Nội dung toàn bài")
            self.assertEqual(result["pub_date"][0].hour, 20)
            self.assertEqual(raw.read_bytes(), before)

    def test_discovery_includes_history_and_keeps_date_filter_for_rss(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            folder = root / "bronze" / "dantri"
            folder.mkdir(parents=True)
            for name in (
                "history_00000001_00000100.orc",
                "20261116_080000.orc",
                "other.orc",
            ):
                write_frame(pl.DataFrame({"title": ["fixture"]}), folder / name)
            with (
                patch("news_platform.preprocessing.run.DATA_DIR", root),
                patch("news_platform.preprocessing.run.DATA_ARTIFACTS_DIR", root / "artifacts"),
                patch("news_platform.preprocessing.run.RSS_SOURCES", {"dantri": {}}),
            ):
                self.assertEqual(len(bronze_snapshots()["dantri"]), 2)
                self.assertEqual(
                    [p.name for p in bronze_snapshots("2026-11-16")["dantri"]],
                    ["20261116_080000.orc"],
                )

    def test_discovery_finds_unpacked_bronze_archive(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            nested = root / "bronze" / "bronze" / "dantri"
            nested.mkdir(parents=True)
            archive_file = nested / "history_00000001_00000100.orc"
            write_frame(pl.DataFrame({"title": ["fixture"]}), archive_file)
            with (
                patch("news_platform.preprocessing.run.DATA_DIR", root),
                patch("news_platform.preprocessing.run.DATA_ARTIFACTS_DIR", root / "artifacts"),
                patch("news_platform.preprocessing.run.RSS_SOURCES", {"dantri": {}}),
            ):
                self.assertEqual(bronze_snapshots()["dantri"], [archive_file])

    def test_streaming_snapshot_includes_receipts_and_is_independent(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "gold" / "streaming" / "provisional.duckdb"
            repo = ProvisionalRepository(source)
            repo.initialize()
            repo.connection.execute(
                "INSERT INTO stream_receipts(article_key,status,raw_payload) VALUES ('test','not_accident','{}')"
            )
            repo.close()
            generation = root / "snapshot"
            counts = snapshot_streaming(root, generation)
            self.assertEqual(counts["receipts"], 1)
            self.assertEqual(counts["articles"], 0)
            with duckdb.connect(
                str(generation / "gold" / "streaming" / "provisional.duckdb"), read_only=True
            ) as connection:
                self.assertEqual(
                    connection.execute("SELECT count(*) FROM stream_receipts").fetchone()[0], 1
                )
            self.assertTrue(source.is_file())

    def test_streaming_keeps_full_body_in_matching_input(self):
        with TemporaryDirectory() as directory:
            repo = ProvisionalRepository(Path(directory) / "stream.duckdb")
            try:
                repo.initialize()
                payload = normalize_article(
                    {
                        "source": "vietnamplus",
                        "link": "https://www.vietnamplus.vn/test-body.vnp",
                        "pub_date": "2026-01-02T08:00:00+07:00",
                        "title": "Xe tải va chạm xe máy tại Hà Nội",
                        "description": "Xe tải va chạm xe máy tại quận Cầu Giấy, Hà Nội khiến 2 người tử vong.",
                        "content": "Chi tiết toàn bài được giữ cho mô hình ghép sự kiện.",
                    }
                )
                processor = ArticleProcessor(
                    repo, MatchConfig(radius_hours=24, semantic_model=None)
                )
                self.assertEqual(processor.process(payload)["status"], "new_event")
                saved = repo.connection.execute(
                    "SELECT extraction_payload FROM provisional_articles"
                ).fetchone()[0]
                self.assertEqual(json.loads(saved)["content"], payload["content"])
                self.assertEqual(processor.process(payload)["status"], "already_processed")
            finally:
                repo.close()


if __name__ == "__main__":
    unittest.main()
