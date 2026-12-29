"""Exercise the optional RSS collector without network or cluster access."""

import unittest
from unittest.mock import Mock, patch

import polars as pl

from news_platform.ingestion import collector as collector


class CollectorTests(unittest.TestCase):
    @patch.object(collector, "crawl_rss")
    def test_partial_feed_failure_host_filter_and_dedup(self, crawl):
        config = dict(
            urls=["bad", "one", "two"],
            meta_keys=[],
            entry_keys=[],
            schema=object,
            language="en",
            domain="example.org",
        )
        crawl.side_effect = [
            TimeoutError(),
            pl.DataFrame({"link": ["https://example.org/a", "https://example.org.invalid/a"]}),
            pl.DataFrame({"link": ["https://example.org/a", "https://www.example.org/b"]}),
        ]
        with self.assertLogs(collector.LOG, level="WARNING"):
            result = collector.fetch_source("test", config)
        self.assertEqual(
            result["link"].to_list(), ["https://example.org/a", "https://www.example.org/b"]
        )
        self.assertEqual(crawl.call_args.kwargs["language"], "en")

    @patch.dict(collector.RSS_SOURCES, {"bad": {}, "good": {}, "next": {}}, clear=True)
    @patch.object(collector, "fetch_source")
    def test_failed_source_does_not_abort_the_next_wave(self, fetch):
        store = Mock()
        frame = pl.DataFrame(
            {"pub_date": ["2026-01-01T02:00:00+07:00", "2026-01-01T08:00:00+07:00"]}
        )
        fetch.side_effect = [TimeoutError(), frame, frame]
        with self.assertLogs(collector.LOG, level="ERROR"):
            result = collector.collect(store, ["bad", "good", "good", "next"], workers=1)
        self.assertEqual(result, ({"good": 2, "next": 2}, {"bad": "TimeoutError"}))
        self.assertEqual(fetch.call_count, 3)
        self.assertEqual(
            [call.args[:2] for call in store.publish.call_args_list],
            [("bronze", "2025-12-31"), ("bronze", "2026-01-01")] * 2,
        )

    @patch.object(collector, "Medallion")
    @patch.object(collector, "collect", return_value=({}, {"vnexpress": "TimeoutError"}))
    def test_once_failure_exits_nonzero_without_sleep(self, collect, storage):
        with (
            patch("sys.argv", ["collector", "--once", "--source", "vnexpress"]),
            patch("builtins.print"),
            self.assertRaises(SystemExit) as failure,
        ):
            collector.main()
        self.assertEqual(failure.exception.code, 1)
        collect.assert_called_once_with(storage.return_value, ["vnexpress"], 3)


if __name__ == "__main__":
    unittest.main()
