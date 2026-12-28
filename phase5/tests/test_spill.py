"""Exercise fixture overflow without loading the real L dataset or any broker."""
from hashlib import sha256
from struct import pack
import unittest
import zlib

from phase5.delivery import Dataset, Ledger


class SpillTests(unittest.TestCase):
    rows = [(b"key-a", b'{"number":0}', 0.0),
            (b"key-b", b'{"number":1}', 0.1),
            (b"key-a", b'{"number":2}', 0.3)]

    def dataset(self, limit):
        data = Dataset(iter(self.rows), len(self.rows), 4, memory_limit=limit)
        self.addCleanup(data.close)
        return data

    def test_mixed_storage_preserves_exact_frames_and_trace(self):
        expected = [(zlib.crc32(key) % 4, key, pack(">Q", i) + raw)
                    for i, (key, raw, _) in enumerate(self.rows)]
        for limit, spilled in ((1000, 0), (21, 40), (1, 60)):
            with self.subTest(limit=limit):
                data = self.dataset(limit)
                self.assertEqual(data.spilled_bytes, spilled)
                self.assertEqual(data.volume, 36)
                self.assertEqual(data.trace, [0.0, 0.1, 0.3])
                self.assertEqual(data.checks, [sha256(raw).digest() for _, raw, _ in self.rows])
                self.assertEqual(len(data.items), 3)
                self.assertEqual(list(data.items), expected)
                self.assertEqual(list(data.items[:2]), expected[:2])
                for i in (2, 0, 1, 2):
                    self.assertEqual(data.items[i], expected[i])
                    self.assertEqual(data.validate((*data.items[i], None)), i)

    def test_spilled_message_corruption_and_key_ordering(self):
        data = self.dataset(1)
        shard, key, wire = data.items[2]
        for bad in ((shard, b"other", wire), (shard, key, wire[:-1]),
                    (shard, key, wire[:7]), (shard, key, wire.replace(b"2", b"3")),
                    ((shard+1) % 4, key, wire)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                data.validate((*bad, None))
        ledger = Ledger(data)
        ledger.receive([(*data.items[i], i) for i in (2, 1, 0)], 1.0)
        self.assertEqual(ledger.ordering, 1)

    def test_bad_inputs_still_rejected(self):
        for rows in (self.rows[:2], list(reversed(self.rows)),
                     self.rows[:2] + [(b"large", b"x" * 7_500_001, 0.5)]):
            with self.subTest(length=len(rows)), self.assertRaises(ValueError):
                Dataset(iter(rows), 3, 4, memory_limit=1)
