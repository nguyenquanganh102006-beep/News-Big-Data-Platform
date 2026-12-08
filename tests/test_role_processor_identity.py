from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from processor_identity import FILES,identity,stable


class ProcessorIdentityTests(unittest.TestCase):
    def test_different_engine_jar_prevents_pooling_repetitions(self):
        result={'processor':'flink','processor_source_sha256':{name:'a'*64 for name in FILES['flink']},
                'engine_jar_sha256':'b'*64}
        first=identity(result)
        result['engine_jar_sha256']='c'*64
        rows=[{'processor_identity':first} for _ in range(4)]+[{'processor_identity':identity(result)}]
        self.assertFalse(stable(rows))

    def test_missing_executed_source_or_jar_fails_closed(self):
        result={'processor':'spark','processor_source_sha256':{}}
        with self.assertRaises(ValueError):identity(result)
        result={'processor':'flink','processor_source_sha256':{name:'a'*64 for name in FILES['flink']}}
        with self.assertRaises(ValueError):identity(result)

    def test_unrelated_processor_edit_does_not_change_native_identity(self):
        result={'processor':'polars','processor_source_sha256':{'storm.py':'a'*64}}
        before=identity(result);result['processor_source_sha256']['storm.py']='b'*64
        self.assertEqual(before,identity(result))
        self.assertTrue(stable([{'processor_identity':before},{'processor_identity':identity(result)}]))
        self.assertFalse(stable([]))
