"""Gold outbox chunking and publication integrity without a live MongoDB instance."""

from datetime import datetime
from unittest import TestCase
from unittest.mock import MagicMock, patch

from bson.codec_options import CodecOptions
import polars as pl

from news_platform.database.gold import read_outbox, write_outbox
from news_platform.matching.kernel import propose_gold


class ReceiptChunkTests(TestCase):
    def setUp(self):
        self.db = MagicMock()
        self.db.codec_options = CodecOptions()
        self.parts = {}
        self.db.revision_chunks.insert_one.side_effect = lambda part, session: self.parts.update(
            {part["_id"]: part}
        )
        self.db.revision_chunks.find_one.side_effect = lambda query: self.parts.get(query["_id"])
        self.session = object()
        self.change = dict(
            _id=12,
            source="stream",
            operation_id="stream-12",
            committed_at=datetime(2026, 9, 1),
            deletes={},
        )

    def test_matching_chunks_preserve_all_reviews_and_failed_write_has_no_receipt(self):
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
                is_duplicate=False,
                review_reasons=[],
            )
            for index in range(205)
        ]
        upserts, _ = propose_gold({}, pl.DataFrame(rows), 4, settings={"semantic_model": None})
        self.assertEqual(len(upserts["reviews"]), 205)
        self.change["upserts"] = upserts
        with patch("news_platform.database.gold.CHUNK_BYTES", 8192):
            with patch.object(
                self.db.revision_chunks,
                "insert_one",
                side_effect=[None, RuntimeError("interrupted")],
            ):
                with self.assertRaisesRegex(RuntimeError, "interrupted"):
                    write_outbox(self.db, self.change, self.session)
                self.db.revisions.insert_one.assert_not_called()
            write_outbox(self.db, self.change, self.session)
        header = self.db.revisions.insert_one.call_args.args[0]
        self.assertGreater(header["chunks"], 1)
        self.assertEqual(read_outbox(self.db, header)["upserts"]["reviews"], upserts["reviews"])

    def test_multiple_chunks_remainder_and_damaged_receipts(self):
        self.change["upserts"] = {
            "catalog": [
                dict(_id=str(index), accident_label="not_accident", title=f"News {index}")
                for index in range(2305)
            ]
        }
        with patch("news_platform.database.gold.CHUNK_BYTES", 4096):
            write_outbox(self.db, self.change, self.session)
        header = self.db.revisions.insert_one.call_args.args[0]
        self.assertEqual(len(self.parts), header["chunks"])
        self.assertGreater(header["chunks"], 2)
        self.assertLess(len(self.parts[f"12:{header['chunks'] - 1}"]["payload"]), 4096)
        self.assertEqual(read_outbox(self.db, header), self.change)
        for call in self.db.revision_chunks.insert_one.call_args_list:
            self.assertIs(call.kwargs["session"], self.session)
        self.parts["12:1"]["payload"] = b"bad"
        with self.assertRaisesRegex(ValueError, "Damaged"):
            read_outbox(self.db, header)
        del self.parts["12:1"]
        with self.assertRaisesRegex(ValueError, "Missing chunk"):
            read_outbox(self.db, header)
