"""No network or persistent project data is used in these local Bronze checks."""

from pathlib import Path
import json
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

import polars as pl
from pyarrow import orc

from news_platform.common.local_orc import read_frame, write_frame
from news_platform.common.bronze_layout import original_path, publish
from news_platform.common.local_files import input_path_for, table_paths
from news_platform.config.preprocessors import latest_bronze_path
from news_platform.preprocessing.run import bronze_snapshots
from news_platform.ingestion import rss_crawler
from scripts.maintenance import crawl_history_500k as crawler, history_inventory


class LocalBronzeOrcTests(TestCase):
    def test_partitioned_rss_retains_selection_and_archive_identity(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = root / "data"
            folder = data / "bronze/news"
            sources = {
                "news": dict(
                    url="unused",
                    bronze_dir=folder,
                    meta_keys=[],
                    entry_keys=[],
                    schema=None,
                    language="vi",
                )
            }
            frame = pl.DataFrame(
                dict(
                    title=["Traffic"],
                    link=["https://example.org/a"],
                    collected_at=["2026-12-28T00:30:00+07:00"],
                )
            )
            with (
                patch.object(rss_crawler, "DEBUG", False),
                patch.object(rss_crawler, "RSS_SOURCES", sources),
                patch.object(rss_crawler, "crawl_rss", return_value=frame),
                patch("news_platform.config.preprocessors.RSS_SOURCES", sources),
                patch("news_platform.preprocessing.run.RSS_SOURCES", sources),
                patch("news_platform.preprocessing.run.DATA_DIR", data),
                patch(
                    "news_platform.preprocessing.run.DATA_ARTIFACTS_DIR", root / "data_artifacts"
                ),
            ):
                captured = Path(rss_crawler.crawl_rss_sources()["news"]["path"])
                self.assertEqual(captured.parent, data / "bronze/2026-12-27")
                self.assertRegex(captured.name, r"^[a-f0-9]{64}\.orc$")
                self.assertTrue(captured.with_suffix(".manifest.json").is_file())
                self.assertEqual(original_path(captured).parent, folder)
                self.assertEqual(latest_bronze_path("news"), captured)
                archive = data / "bronze/bronze/news"
                archive.mkdir(parents=True)
                (archive / original_path(captured).name).write_bytes(captured.read_bytes())
                self.assertEqual(bronze_snapshots()["news"], [captured])

    def test_english_summary_paths_resolve_after_capture_moves(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "data/bronze/english"
            frame = pl.DataFrame({"title": ["Test"]})
            for name in ["seeds/run/articles", "rss/run/example.org", "expanded/run/site/bodies"]:
                path = root / (name + ".orc")
                path.parent.mkdir(parents=True)
                write_frame(frame, path)
                target = publish(path)
                self.assertEqual(input_path_for(path), target)
                self.assertEqual(list(table_paths(path.parent, "*")), [target])
            self.assertEqual(list(table_paths(root / "expanded/run", "*/bodies")), [target])

    def test_rss_writes_snappy_and_preserves_exclusive_names(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            sources = {
                "news": dict(
                    url="unused",
                    bronze_dir=root,
                    meta_keys=[],
                    entry_keys=[],
                    schema=None,
                    language="vi",
                )
            }
            frame = pl.DataFrame(
                dict(title=["Đường bộ"], link=["https://example.com/a"], content=[None])
            )
            with (
                patch.object(rss_crawler, "DEBUG", False),
                patch.object(rss_crawler, "RSS_SOURCES", sources),
                patch.object(rss_crawler, "crawl_rss", return_value=frame),
            ):
                first = Path(rss_crawler.crawl_rss_sources()["news"]["path"])
                second = Path(rss_crawler.crawl_rss_sources()["news"]["path"])
            self.assertNotEqual(first, second)
            for path in (first, second):
                self.assertEqual(path.suffix, ".orc")
                self.assertEqual(orc.ORCFile(str(path)).compression, "SNAPPY")
                self.assertTrue(read_frame(path).equals(frame))
            self.assertFalse(list(root.rglob("*.parquet")))

    def test_supplement_reuses_migrated_shards_during_offline_resume(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            bronze = root / "bronze"
            source = dict(domain="vnexpress.net", source="vnexpress", language="vi")
            item = dict(
                link="https://vnexpress.net/tai-nan-giao-thong-1234567.html",
                title="Test",
                pub_date="2026-01-01T00:00:00Z",
                date_basis="rss",
            )
            with patch.multiple(
                crawler,
                HOME=root,
                STOP=root / "STOP",
                BRONZE=bronze,
                LIMIT=0,
                TARGET=None,
                sources=lambda: [source],
                supplement_index=set,
                urls=lambda *_: iter([("rss_ok", [item])]),
                year_of=lambda _: 2026,
            ):
                crawler.run(supplement=True)
                crawler.run(supplement=True)
            [path] = bronze.rglob("*.orc")
            self.assertEqual(read_frame(path)["link"].to_list(), [item["link"]])
            self.assertEqual(orc.ORCFile(str(path)).compression, "SNAPPY")
            self.assertEqual(json.loads((root / "progress.json").read_bytes())["saved"], 1)
            self.assertFalse(list(bronze.rglob("*.parquet")))

    def test_inventory_reads_migrated_columns_in_schema_order_without_duplicate_stems(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            bronze = root / "data/bronze"
            bronze.mkdir(parents=True)
            home = root / "artifacts"
            frame = pl.DataFrame(dict(title=["News"], url=["https://example.com/news"]))
            write_frame(frame, bronze / "entries.orc")
            legacy = pl.DataFrame(dict(title=["Other"], url=["https://example.com/other"]))
            legacy.write_parquet(bronze / "entries.parquet")
            write_frame(legacy, bronze / "discovered.orc")
            write_frame(legacy, bronze / "backfill500k_1.orc")
            with patch.multiple(history_inventory, ROOT=root, BRONZE=bronze, HOME=home):
                history_inventory.inventory()
            self.assertEqual(
                (home / "existing_articles.bin").read_bytes(),
                history_inventory.key(frame["url"][0]),
            )
