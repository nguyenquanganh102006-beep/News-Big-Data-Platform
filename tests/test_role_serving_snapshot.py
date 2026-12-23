from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from serving_probe import verified_snapshot


class SnapshotTests(unittest.TestCase):
    def test_repair_and_reuse(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            source, alias = base/"source", base/"alias"
            stream = "gold/streaming/provisional.duckdb"
            for name in ("gold/batch/canonical.duckdb", stream):
                (source/name).parent.mkdir(parents=True)
                (source/name).write_bytes(b"complete")
            hashes = verified_snapshot(source,alias)
            for damaged in (b"trunc",b"badbytes"):
                (alias/stream).write_bytes(damaged)
                with patch("serving_probe.shutil.copytree",side_effect=OSError):
                    with self.assertRaises(OSError):
                        verified_snapshot(source,alias)
                self.assertEqual((alias/stream).read_bytes(),damaged)
                self.assertEqual(verified_snapshot(source,alias),hashes)
                self.assertEqual((alias/stream).read_bytes(),b"complete")
            with patch("serving_probe.shutil.copytree") as copy:
                verified_snapshot(source,alias)
                copy.assert_not_called()
            self.assertEqual(len(list(base.glob("incomplete-*"))),2)
