from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
import json

import polars as pl
import pyarrow as pa
from pyarrow import orc

from news_platform.common.local_orc import num_rows, read_frame, read_table, write_frame
from scripts.maintenance import migrate_local_orc as migration


class LocalOrcTests(TestCase):
    def test_live_pointer_excludes_external_archives(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "data"
            root.mkdir()
            local = root / "table.parquet"
            external = Path(tmp) / "archive.parquet"
            for path in (local, external):
                write_frame(pl.DataFrame({"value": [1]}), path.with_suffix(".orc"))
            pointer = root / "filter_current.json"
            original = json.dumps({"paths": [str(local), str(external)]}).encode()
            pointer.write_bytes(original)
            logs = Path(tmp) / "backup"
            with patch.multiple(migration, ROOT=root, LOG=logs):
                migration.update_pointers()
                migration.update_pointers()
            self.assertEqual(
                json.loads(pointer.read_bytes())["paths"],
                [str(local.with_suffix(".orc")), str(external)],
            )
            self.assertEqual((logs / "pointers" / pointer.name).read_bytes(), original)

    def test_logical_types_and_column_order(self):
        frame = pl.DataFrame(
            {
                "when": [datetime(2026, 1, 1, tzinfo=timezone.utc), None],
                "id": [2**64 - 1, 0],
                "missing": [None, None],
                "nested": [[None], []],
                "text": ["đường bộ", ""],
            },
            schema_overrides={"id": pl.UInt64},
        )
        for df in [frame, frame.head(0)]:
            stream = BytesIO()
            write_frame(df, stream)
            payload = stream.getvalue()
            self.assertEqual(orc.ORCFile(pa.BufferReader(payload)).compression, "SNAPPY")
            self.assertEqual(num_rows(stream), df.height)
            self.assertEqual(read_frame(payload).schema, df.schema)
            self.assertTrue(read_frame(stream).equals(df))
            self.assertEqual(read_table(payload, ["text", "id"]).column_names, ["text", "id"])

    def test_migration_retains_original_and_checkpoint(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "data"
            logs = Path(tmp) / "artifacts"
            domain = root / "bronze" / "news"
            domain.mkdir(parents=True)
            checkpoint = domain / "export_checkpoint.json"
            checkpoint.write_bytes(b'{"rowid": 123}')
            old = domain / "sample.parquet"
            frame = pl.DataFrame({"title": ["sample"], "extra": [None]})
            frame.write_parquet(old)
            before = old.read_bytes()
            with patch.multiple(migration, ROOT=root, LOG=logs):
                with migration.ThreadPoolExecutor(1) as pool:
                    from io import StringIO

                    log = StringIO()
                    self.assertEqual(migration.migrate_leaf(domain, [old], log, pool), 1)
                    entry = json.loads(log.getvalue())
                self.assertEqual(Path(entry["backup"]).read_bytes(), before)
                self.assertFalse(old.exists())
                self.assertTrue(read_frame(old.with_suffix(".orc")).equals(frame))
                self.assertEqual(checkpoint.read_bytes(), b'{"rowid": 123}')

    def test_reject_conflicting_destination(self):
        from io import StringIO

        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "data"
            root.mkdir()
            src = root / "a.parquet"
            pl.DataFrame({"x": [1]}).write_parquet(src)
            write_frame(pl.DataFrame({"x": [2]}), src.with_suffix(".orc"))
            with patch.multiple(migration, ROOT=root, LOG=Path(tmp) / "backup"):
                with self.assertRaises(ValueError):
                    migration.migrate(src, StringIO())
            self.assertTrue(src.exists())
