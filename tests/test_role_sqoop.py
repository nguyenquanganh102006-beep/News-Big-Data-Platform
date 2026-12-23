from pathlib import Path
import sys
import unittest

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from sqoop_probe import check_rows, decode, encode
from file_formats import logical_digest


class SqoopTests(unittest.TestCase):
    def setUp(self):
        self.data = pa.table({'text': ['tai nạn\t\n道路', '', None, 'N', 'null', 'S', '\u2029']})
        self.rows = [(i, encode(v)) for i, v in enumerate(self.data['text'].to_pylist())]

    def test_ordinal_roundtrip(self):
        self.assertEqual(check_rows(reversed(self.rows), self.data), logical_digest(self.data))
        self.assertEqual(encode(''), 'S')
        self.assertIsNone(encode(None))
        self.assertNotIn('\t', self.rows[0][1])
        self.assertNotIn('\n', self.rows[0][1])

    def test_duplicate_or_missing_ordinal(self):
        for changed in (self.rows[:-1], self.rows + self.rows[:1], self.rows + [(-1, None)]):
            with self.assertRaises(ValueError):
                check_rows(changed, self.data)

    def test_value_changes(self):
        with self.assertRaises(ValueError):
            check_rows(self.rows[:2] + [(2, 'S')] + self.rows[3:], self.data)
        for value in ['N', 'S@bad', '']:
            with self.assertRaises(ValueError):
                decode(value)
