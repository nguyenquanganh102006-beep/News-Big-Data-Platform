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
from layout_replay import read_checked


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

    def test_full_replay_checks_both_bytes_and_original_order(self):
        table = self.data()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'private'
            store = ParquetLayout(afs.LocalFileSystem(), root.as_posix())
            manifest = store.write(table, layout(table, 1))
            _, scan = store.read()
            parts = manifest['parts']
            proof = dict(input_rows=table.num_rows, full_read_proof=scan, files=len(parts),
                         output_bytes=sum(p['bytes'] for p in parts), logical_sha256=logical_digest(table),
                         input_logical_sha256=logical_digest(table))
            raw, metrics = read_checked(store, proof)
            self.assertEqual(raw.to_dicts(), table.to_pylist())
            self.assertEqual(metrics['logical_sha256'], logical_digest(table))
            parts[0]['ordinals'], parts[1]['ordinals'] = parts[1]['ordinals'], parts[0]['ordinals']
            (root / 'manifest.json').write_text(json.dumps(manifest), encoding='utf8')
            with self.assertRaisesRegex(ValueError, 'replay order'):
                read_checked(store, proof)
            (root / parts[0]['path']).write_bytes(b'corrupted')
            with self.assertRaisesRegex(ValueError, 'checksum'):
                read_checked(store, proof)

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
