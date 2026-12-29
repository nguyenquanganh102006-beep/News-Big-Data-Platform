from datetime import datetime, timezone
import json
import unittest

import pyarrow as pa
from pyarrow import orc

from news_platform.storage.orc_v2 import VERSION, decode, encode, schema


class OrcV2Test(unittest.TestCase):
    def test_bronze_raw_and_typed_utc(self):
        rows = [
            {
                "article_key": "a",
                "pub_date": "2026-12-01T01:00:00.001234+07:00",
                "language": "vi",
                "title": "Tin mới",
                "content": "",
                "metadata": {"url": None},
            },
            {"article_key": "b", "pub_date": "Wed, 25 Nov 2026 19:00:00 +0000"},
            {"article_key": "c", "pub_date": "invalid", "title": None},
            {"article_key": "d", "raw_payload": [], "pub_date": "2899-06-01T00:00:00Z"},
        ]
        data = encode("bronze", rows)
        self.assertEqual(data, encode("bronze", rows))
        self.assertEqual(decode("bronze", data), rows)
        file = orc.ORCFile(pa.BufferReader(data))
        self.assertEqual(file.compression, "SNAPPY")
        self.assertEqual(file.schema.field("published_at").type, pa.timestamp("ns", tz="UTC"))
        projection = file.read(columns=["article_key", "published_at", "_schema_version"])
        self.assertNotIn("content", projection.column_names)
        self.assertEqual(projection["_schema_version"].to_pylist(), [VERSION] * 4)
        self.assertEqual(
            projection["published_at"].to_pylist(),
            [
                datetime(2026, 11, 30, 18, 0, 0, 1234, tzinfo=timezone.utc),
                datetime(2026, 11, 25, 19, 0, tzinfo=timezone.utc),
                None,
                None,
            ],
        )

    def test_silver_missing_null_empty_and_unknown(self):
        rows = [
            {
                "article_key": "a",
                "published_at": "2026-12-01T01:00:00.001234+07:00",
                "is_duplicate": False,
                "duplicate_similarity": 0.987,
                "injuries": 0,
                "fatalities": None,
                "vehicles": ["ô tô", None],
                "incident_types": [],
                "extraction_evidence": {"region": [{"value": "Hà Nội"}]},
                "processing_version": "v1",
                "input_fingerprint": "abc",
                "bronze_reference": "p#1",
                "future": ["x", {"中文": True}],
                "extras_json": 123,
                "published_text": "original",
            },
            {"published_at": None, "accident_label": None, "review_reasons": None},
            {
                "title": "",
                "injuries": "unknown",
                "fatalities": True,
                "review_reasons": [],
                "duplicate_similarity": 1,
                "revision": 2**80,
                "_layer": "not physical",
            },
            {},
        ]
        for layer in ("silver/stream", "silver/batch"):
            with self.subTest(layer=layer):
                data = encode(layer, rows)
                restored = decode(layer, data)
                self.assertEqual(
                    json.dumps(rows, sort_keys=True), json.dumps(restored, sort_keys=True)
                )
                table = orc.ORCFile(pa.BufferReader(data)).read(
                    columns=["injuries", "vehicles", "is_duplicate"]
                )
                self.assertEqual(table["injuries"].to_pylist(), [0, None, None, None])
                self.assertEqual(table["is_duplicate"].to_pylist(), [False, None, None, None])
                self.assertEqual(table["vehicles"].to_pylist(), [["ô tô", None], None, None, None])
                self.assertTrue(all(field.nullable for field in schema(layer)))

    def test_gold_metadata(self):
        rows = [
            {
                "_id": "e",
                "collection": "events",
                "revision": 124,
                "article_count": 3,
                "total_fatalities": None,
                "total_injuries": 5,
                "anchor_article_key": "abc",
                "payload": {"evidence": [None, False], "lineage": [["a", 3]]},
            }
        ]
        data = encode("gold", rows)
        self.assertEqual(decode("gold", data), rows)
        self.assertEqual(
            orc.ORCFile(pa.BufferReader(data)).schema.field("revision").type, pa.int64()
        )

    def test_rejects_layer_mismatch_and_empty_shard(self):
        data = encode("silver/stream", [{"source": "foo"}])
        with self.assertRaises(ValueError):
            decode("silver/batch", data)
        with self.assertRaises(ValueError):
            decode("bronze", data)
        with self.assertRaises(ValueError):
            encode("gold", [])
        with self.assertRaises(ValueError):
            encode("wrong", [{}])
        with self.assertRaises(ValueError):
            encode("bronze", ["not a row"])
