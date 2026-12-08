import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from compact_gold_copies import compact_copy


class CompactGold(unittest.TestCase):
    def test_compression_success_preserves_bytes_and_records_physical_sizes(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'provisional.duckdb';path.write_bytes(b'gold')
            with patch('compact_gold_copies.allocated_bytes',side_effect=[4096,1024]),patch('compact_gold_copies.subprocess.run',return_value=SimpleNamespace(returncode=0,stdout='',stderr='')):
                report=compact_copy(path)
            self.assertEqual(report['status'],'compressed_bytes_unchanged')
            self.assertEqual(path.read_bytes(),b'gold')
            self.assertEqual(report['allocated_before']-report['allocated_after'],3072)

    def test_changed_logical_bytes_are_rejected_even_when_command_returns_success(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'canonical.duckdb';path.write_bytes(b'gold')
            def corrupt(*args,**kwargs):
                path.write_bytes(b'bad!');return SimpleNamespace(returncode=0,stdout='',stderr='')
            with patch('compact_gold_copies.allocated_bytes',return_value=4096),patch('compact_gold_copies.subprocess.run',side_effect=corrupt):
                with self.assertRaises(AssertionError):compact_copy(path)
            report=json.loads(next(Path(directory).glob('gold_copy_compression_*.json')).read_text())
            self.assertEqual(report['status'],'failed')


if __name__=='__main__':unittest.main()
