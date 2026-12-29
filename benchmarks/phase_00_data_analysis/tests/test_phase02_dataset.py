import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from scripts.phase02_dataset import REFERENCE, build, verify
from a2.config import BATCH_HOURS, BATCH_SECONDS, CRAWL_SECONDS, SCAN_SECONDS, STREAM_HOURS


class DatasetTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.ref = self.root / "ref"
        self.ref.mkdir()
        self.out = self.root / "dataset"
        self.cfg = json.loads((REFERENCE / "config.json").read_bytes())
        for s in self.cfg["scenarios"].values():
            if s["unit"] == "input_rows":
                s["expected"] = 2 if s["new"] == "normal" else 1
        (self.ref / "config.json").write_text(json.dumps(self.cfg))
        (self.ref / "sources.txt").write_text("vnexpress/test.parquet\n")
        (self.root / "vnexpress").mkdir()
        self.rows = [dict(title="Tin", description=None, content=None,
                          link=f"https://vnexpress.net/{day}.html",
                          pub_date=f"2026-10-{day}T00:00:00+07:00",
                          collected_at="2026-10-20T10:00:00Z")
                     for day in [18, 17, 17, 15, 14, 13, 20]]
        self.write()

    def write(self):
        pq.write_table(pa.Table.from_pylist(self.rows), self.root / "vnexpress/test.parquet")

    def test_rebuild_boundaries_and_tamper(self):
        build(self.root, self.out, self.ref, freeze=True)
        m = verify(self.out, self.ref)
        self.assertEqual(m["corpus_rows"], 5)
        self.assertEqual(m["splits"]["normal"]["duplicate_url_rows"], 1)
        self.assertEqual(m["splits"]["history"]["rows"], 2)
        self.assertEqual(m["splits"]["stress_history"]["rows"], 3)
        self.assertEqual(m["splits"]["stress"]["content"]["missing"], 1)
        second = self.root / "again"
        build(self.root, second, self.ref)
        self.assertEqual(m, verify(second, self.ref))
        with self.assertRaises(FileExistsError):
            build(self.root, second, self.ref)
        (second / "normal.jsonl").write_bytes(b"")
        with self.assertRaisesRegex(ValueError, "checksum"):
            verify(second, self.ref)
        self.rows[1]["title"] = "changed"
        self.write()
        with self.assertRaisesRegex(ValueError, "payload"):
            build(self.root, self.root / "drift", self.ref)

    def test_no_leakage(self):
        self.rows[3]["link"] = self.rows[1]["link"]
        self.write()
        with self.assertRaisesRegex(ValueError, "leakage"):
            build(self.root, self.out, self.ref, freeze=True)

    def test_config_matches_a2(self):
        self.assertEqual([self.cfg[k] for k in ("batch_hours", "stream_hours", "batch_seconds",
                                                "crawl_seconds", "scan_seconds")],
                         [BATCH_HOURS, STREAM_HOURS, BATCH_SECONDS, CRAWL_SECONDS, SCAN_SECONDS])
