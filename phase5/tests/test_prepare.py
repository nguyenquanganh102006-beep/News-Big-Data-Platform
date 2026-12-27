import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from phase5 import prepare as p


class FixtureTest(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        home = patch.object(p, "HERE", self.root)
        home.start()
        self.addCleanup(home.stop)
        self.path = self.root / "smoke.bin"
        self.meta = self.root / "smoke.json"
        def rows():
            for i in range(100):
                article = {"source":"test", "title":"thử" if i <= 3 else "different"}
                value = json.dumps(dict(article=article, bronze_sha256="a"*64)).encode()
                yield 10000+i*500000, f"input:{i}", b"a"*64, value
        self.meta.write_text(json.dumps(p._write(self.path, "smoke", rows())), encoding="utf8")

    def test_timing_and_key_distribution(self):
        info = p.verify("smoke", self.root)
        self.assertEqual((info["changed_raw_fields"], info["repeated_raw_fields"]), (1, 98))
        items = list(p.records("smoke", self.root))
        self.assertEqual(items[0][0], b"a"*64)
        self.assertEqual(items[-1][2], 49.5)
        self.assertEqual(info["arrivals_nonempty_5s_buckets"]["0"], 10)

    def test_corruption_and_truncation(self):
        data = self.path.read_bytes()
        for bad in (data[:-1], data+b"x", data[:12]+b"!"+data[13:], data[:10]):
            self.path.write_bytes(bad)
            with self.assertRaises(ValueError):
                p.verify("smoke", self.root)

    def test_locked_metadata_and_guard(self):
        (self.root / "fixtures").mkdir()
        (self.root / "fixtures/smoke.json").write_bytes(self.meta.read_bytes())
        obj = json.loads(self.meta.read_bytes())
        obj["max_bytes"] += 1
        self.meta.write_text(json.dumps(obj))
        with self.assertRaises(ValueError):
            p.manifest("smoke", self.root)
        with patch.dict(os.environ, PHASE5_PREPARED_GUARD="0"):
            with self.assertRaises(RuntimeError):
                p.prepare("S")
