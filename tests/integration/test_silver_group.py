"""Verify schema migration, sparse fields and grouped lineage without network."""

from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import Mock

import pyarrow as pa
from pyarrow import orc

from news_platform.storage.medallion import Medallion, digest, json_bytes, silver_member
from news_platform.streaming.worker import StreamProcessor
from tests.integration.test_stream import MemoryFiles, article, message


class SilverGroupTests(TestCase):
    def test_legacy_read_and_new_immutable_name(self):
        storage = Medallion(MemoryFiles())
        original = [dict(article(), unset=None, extension={"a": [1, "x"]})]
        out = BytesIO()
        orc.write_table(
            pa.table({"row_json": [json.dumps(original[0])]}), out, compression="snappy"
        )
        payload = out.getvalue()
        stem = "bronze/2026-06-14/" + digest(b"test")
        storage.hdfs.publish(stem + ".orc", payload)
        storage.hdfs.publish(
            stem + ".manifest.json",
            json_bytes(
                dict(
                    schema_version=1,
                    observation="test",
                    rows=1,
                    format="orc+snappy",
                    path=stem + ".orc",
                    sha256=digest(payload),
                )
            ),
        )
        key = storage.publish("bronze", "2026-06-14", "test", original)
        self.assertNotEqual(key, stem + ".manifest.json")
        versions = set()
        for _, manifest in storage.manifests("bronze"):
            self.assertEqual(storage.rows(manifest), original)
            versions.add(manifest["schema_version"])
        self.assertEqual(versions, {1, 2})

    def test_hourly_grouping_and_read_by_key(self):
        storage = Medallion(MemoryFiles())
        with TemporaryDirectory() as folder:
            processor = StreamProcessor(Mock(), storage, Path(folder), enrich=False)
            self.addCleanup(processor.pool.shutdown)
            ready = [
                processor.prepare(
                    message(
                        article(
                            link=f"https://vnexpress.net/a-{i}.html",
                            pub_date=f"2026-06-14T{hour}:00:00Z",
                        ),
                        i,
                    ),
                    None,
                )
                for i, hour in enumerate(("09", "09", "10"))
            ]
            processor.publish_wave(ready)
            self.assertEqual(ready[0].manifest, ready[1].manifest)
            self.assertNotEqual(ready[0].manifest, ready[2].manifest)
            self.assertEqual(len(list(storage.manifests("silver/stream"))), 2)
            for item in ready:
                rows = storage.rows(json.loads(storage.hdfs.read(item.manifest)))
                self.assertEqual(silver_member(rows, item.raw["article_key"]), item.provenance)
            with self.assertRaises(ValueError):
                silver_member(rows * 2, ready[-1].raw["article_key"])
