"""The payload persisted into matching must not change merely due to cache."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import polars as pl
from news_platform.common.state import normalize_capture, signature
from news_platform.common.processing import prepare
from news_platform.matching.adapter import fingerprint, json_text


class PrepareCacheIdentityTests(unittest.TestCase):
    def test_reopened_cache_preserves_exact_payload_and_repository_fingerprint(self):
        article = dict(
            source="vnexpress",
            title="Hai xe tải va chạm tại Hà Nội, một người chết",
            description="Vụ tai nạn xảy ra sáng nay trên đường Nguyễn Trãi.",
            content="",
            link="https://vnexpress.net/cache-contract-123.html",
            pub_date="2026-11-30T03:05:06+00:00",
        )
        raw = normalize_capture(article, "isolated-cache-regression")
        frame = pl.DataFrame([dict(raw, input_fingerprint=signature(raw))])
        with TemporaryDirectory() as directory:
            fresh, _ = prepare(frame, Path(directory), enrich=False)
            # prepare reads ORC/version from disk on each call; this is the
            # same cache-reopening path used after the owner process restarts.
            cached, _ = prepare(frame, Path(directory), enrich=False)
            self.assertEqual(fresh.schema, cached.schema)
            for name in ("body_fetch_status", "body_fetch_url"):
                self.assertEqual(fresh.schema[name], pl.String)
            before, after = fresh.row(0, named=True), cached.row(0, named=True)
            self.assertEqual(json_text(before), json_text(after))
            self.assertEqual(fingerprint(before), fingerprint(after))
