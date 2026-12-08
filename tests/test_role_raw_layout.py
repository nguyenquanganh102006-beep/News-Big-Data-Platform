import json
from pathlib import Path
import sys
import tempfile
import unittest

import pyarrow as pa
import pyarrow.fs as afs

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from file_formats import logical_digest,raw_schema
from raw_layout import ParquetLayout,layout,month


class RawLayout(unittest.TestCase):
    def data(self):
        return pa.Table.from_pylist([
            {'title':'Bài tháng hai','pub_date':'2026-02-03T08:00:00+07:00','content':None},
            {'title':'Crash in January','pub_date':'2026-01-02T12:00:00Z','content':''},
            {'title':'Đầu tháng theo giờ địa phương','pub_date':'2026-02-01T00:30:00+07:00','content':'🚗'},
            {'title':'Undated preserved','pub_date':None,'content':'a\nb'},
        ],schema=raw_schema(['title','pub_date','content']))

    def test_partition_pruning_preserves_original_replay_order(self):
        table=self.data()
        with tempfile.TemporaryDirectory() as directory:
            store=ParquetLayout(afs.LocalFileSystem(),Path(directory).as_posix()+'/private')
            store.write(table,layout(table,1))
            restored,proof=store.read(verify_bytes=True)
            self.assertEqual(logical_digest(restored),logical_digest(table))
            selected,pruned=store.read('2026-01',columns=['content','title'])
            self.assertEqual(logical_digest(selected),logical_digest(table.take([1,2]).select(['content','title'])))
            self.assertEqual(len(pruned['opened']),2)
            self.assertLess(len(pruned['opened']),pruned['manifest_parts'])
            with self.assertRaises(FileExistsError):store.write(table,layout(table,1))

    def test_invalid_or_traversing_manifest_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)/'private';root.mkdir()
            store=ParquetLayout(afs.LocalFileSystem(),root.as_posix())
            manifest={'version':1,'columns':['title'],'rows':1,'parts':[{'path':'../other.parquet','ordinals':[0]}]}
            (root/'manifest.json').write_text(json.dumps(manifest))
            with self.assertRaises(ValueError):store.read()

    def test_utc_month_missing_and_naive(self):
        self.assertEqual(month('2026-02-01T00:30:00+07:00'),'2026-01')
        for value in (None,'invalid','2026-02-01T00:00:00'):self.assertEqual(month(value),'undated')


if __name__=='__main__':unittest.main()
