import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

import pyarrow as pa

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from file_formats import RawFormat,logical_digest,raw_schema


class FormatContract(unittest.TestCase):
    def test_roundtrip_preserves_null_empty_unicode_and_projection(self):
        table=pa.Table.from_pylist([
            {'title':'Va chạm ở Đắk Lắk 🚗','content':None,'link':'https://example/a'},
            {'title':'Crash in São Paulo','content':'','link':None},
            {'title':'','content':'a\nb\x00c','link':'https://example/b'},
        ],schema=raw_schema(['title','content','link']))
        formats=['parquet','orc']
        if importlib.util.find_spec('fastavro'):formats.append('avro')
        with tempfile.TemporaryDirectory() as root:
            for name in formats:
                with self.subTest(format=name):
                    adapter=RawFormat(name,table.column_names);path=Path(root)/('data.'+name)
                    adapter.write(path,table)
                    self.assertEqual(logical_digest(table),logical_digest(adapter.read(path)))
                    self.assertEqual(logical_digest(table.select(['link','title'])),
                                     logical_digest(adapter.read(path,['link','title'])))
                    with self.assertRaises(FileExistsError):adapter.write(path,table)

    def test_digest_distinguishes_null_empty_and_order(self):
        schema=raw_schema(['title'])
        tables=[pa.Table.from_pylist(rows,schema=schema) for rows in
                ([{'title':None}],[{'title':''}],[{'title':'a'},{'title':'b'}],[{'title':'b'},{'title':'a'}])]
        self.assertEqual(len({logical_digest(table) for table in tables}),4)


if __name__=='__main__':unittest.main()
