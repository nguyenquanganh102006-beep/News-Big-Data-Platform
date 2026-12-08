from datetime import date,datetime,timezone,timedelta
from decimal import Decimal
import json
from pathlib import Path
import sys
import tempfile
import unittest

import duckdb

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from serving_snapshot import pack,unpack,encode_cell,decode_cell,row_digest,export_duckdb,load_object


class ServingSnapshot(unittest.TestCase):
    def test_typed_null_zero_json_null_lists_and_timestamps(self):
        cells=[None,False,0,0.0,'',Decimal('1.2300'),b'\x00\xff',date(2026,12,2),
               datetime(2026,12,2,10,tzinfo=timezone(timedelta(hours=7))),['VN',None,'US']]
        for value in cells:self.assertEqual(unpack(pack(value)),value)
        self.assertEqual(len({json.dumps(pack(value),sort_keys=True) for value in (None,False,0,0.0,'')}),5)
        self.assertNotEqual(encode_cell(None,'JSON'),encode_cell('null','JSON'))
        self.assertEqual(decode_cell(encode_cell('null','JSON')),'null')
        self.assertEqual(encode_cell('{"b":2,"a":1}','JSON'),encode_cell('{"a":1,"b":2}','JSON'))
        with self.assertRaises(ValueError):encode_cell('{"a":1,"a":2}','JSON')

    def test_multiset_hash_ignores_order_but_not_duplicate_rows(self):
        columns=[{'name':'x','sql_type':'VARCHAR'}]
        first,second=[pack('a')],[pack('b')]
        self.assertEqual(row_digest(columns,[first,second]),row_digest(columns,[second,first]))
        self.assertNotEqual(row_digest(columns,[first,second]),row_digest(columns,[first,second,second]))

    def test_export_includes_base_and_view_without_mutating_source_and_rejects_tampering(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);source=root/'input.duckdb'
            with duckdb.connect(str(source)) as db:
                db.execute('CREATE TABLE canonical_example(id BIGINT,body VARCHAR,payload JSON,urls VARCHAR[],published_at TIMESTAMPTZ)')
                db.execute("INSERT INTO canonical_example VALUES(1,?,NULL,?,TIMESTAMPTZ '2026-12-02 03:00:00+00'),(2,'',JSON 'null',NULL,NULL)",
                           ['English\u2029Tiếng Việt',['https://example/a',None]])
                db.execute('CREATE VIEW canonical_derived AS SELECT id,body FROM canonical_example')
                db.execute('CHECKPOINT')
            output=root/'fixture';manifest=export_duckdb(source,output,'canonical_')
            self.assertEqual({item['source_kind'] for item in manifest['objects']},{'BASE TABLE','VIEW'})
            for spec in manifest['objects']:
                rows=load_object(output,spec);self.assertEqual(len(rows),2)
            spec=manifest['objects'][0];(output/spec['file']).write_text('[]\n')
            with self.assertRaises(ValueError):load_object(output,spec)
            with self.assertRaises(FileExistsError):export_duckdb(source,output,'canonical_')


if __name__=='__main__':unittest.main()
