from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock, patch

import polars as pl

from news_platform.common.local_orc import read_frame, write_frame
from news_platform.preprocessing.historical import preprocess_historical_files
from news_platform.preprocessing.run import bronze_snapshots
from news_platform.database.gold import GoldStore
from news_platform.matching.kernel import propose_gold
from news_platform.storage.medallion import Medallion, json_bytes
from news_platform.streaming.worker import StreamProcessor
from tests.integration.test_stream import MemoryFiles, article, message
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

    def test_stream_receipt_survives_catalog_replacement(self):
        db = MagicMock()
        store = GoldStore(db)
        db.revisions.find_one.return_value = None
        db.__getitem__.return_value = db.catalog
        changes = {"catalog": [{"_id": "key", "accident_label": "not_accident"}]}
        with patch.object(store, "_transaction", side_effect=lambda action: action("session")):
            self.assertEqual(store.commit("msg", 0, changes, {}, source="stream"), 1)
            receipt = db.revisions.insert_one.call_args.args[0]
            changes["catalog"][0]["accident_label"] = "accident"
            self.assertEqual(receipt["upserts"]["catalog"][0]["accident_label"], "not_accident")
            db.revisions.find_one.return_value = receipt
            self.assertEqual(store.commit("msg", 1, changes, {}, source="stream"), 1)
            db.catalog.bulk_write.assert_called_once()
            db.revisions.insert_one.assert_called_once()

    def test_streaming_keeps_full_body_in_matching_input(self):
        raw = article(
            source="vietnamplus",
            link="https://www.vietnamplus.vn/test-body.vnp",
            title="Xe tải va chạm xe máy tại Hà Nội",
            description="Xe tải va chạm xe máy tại quận Cầu Giấy, Hà Nội khiến 2 người tử vong.",
            content="Chi tiết toàn bài được giữ cho mô hình ghép sự kiện.",
        )
        store = MagicMock()
        store.db.revisions.find_one.return_value = None
        store.db.catalog.find_one.return_value = None
        store.commit.return_value = 3
        payload = json_bytes(message(raw))
        with TemporaryDirectory() as directory:
            processor = StreamProcessor(store, Medallion(MemoryFiles()), directory, enrich=False)
            self.addCleanup(processor.pool.shutdown)
            with (
                patch(
                    "news_platform.streaming.worker.stream_snapshot",
                    return_value=(2, {"catalog": [], "extracted": []}),
                ),
                patch(
                    "news_platform.streaming.worker.propose_gold",
                    partial(propose_gold, settings={"semantic_model": None}),
                ),
            ):
                self.assertEqual(processor.commit(payload), 3)
            operation, revision, upserts, _ = store.commit.call_args.args
            self.assertEqual(revision, 2)
            [saved] = upserts["articles"]
            self.assertEqual(json.loads(saved["extraction_payload"])["content"], raw["content"])
            store.db.revisions.find_one.return_value = {"operation_id": operation, "_id": 3}
            self.assertEqual(processor.commit(payload), 3)
            store.commit.assert_called_once()


if __name__ == "__main__":
    unittest.main()
