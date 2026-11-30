import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from a2.state import State
from a2.bulk_state import BulkState


def record(offset, **changes):
    article=dict(source='vnexpress',title='Road crash reported',description='A road accident report.',
                 content='',pub_date='2026-01-02T08:00:00+00:00',link='https://vnexpress.net/report-1234567.html')
    article.update(changes)
    return SimpleNamespace(topic='test',partition=0,offset=offset,
        value=json.dumps(dict(article=article,bronze_reference=f'capture/{offset}')).encode())


class BulkTests(unittest.TestCase):
    def test_same_as_reference_with_ordered_updates_and_replays(self):
        with TemporaryDirectory() as directory:
            reference=State(Path(directory)/'reference.duckdb');bulk=BulkState(Path(directory)/'bulk.duckdb')
            try:
                batches=[[record(0),record(1,content='Saved article body.'),record(2,pub_date='2026-01-01T08:00:00Z')],
                         [record(3),record(4,content='Changed body.')],
                         [record(3),record(5,source='unknown')]]
                for batch in batches:
                    self.assertEqual(reference.ingest(batch),bulk.ingest(batch))
                    self.assertEqual(reference.frame().to_dicts(),bulk.frame().to_dicts())
                    self.assertEqual(reference.counts(),bulk.counts())
                    self.assertEqual(reference.meta('revision'),bulk.meta('revision'))
                self.assertEqual(reference.ingest([record(6),record(6)]),bulk.ingest([record(6),record(6)]))
                before=bulk.frame().to_dicts()
                with self.assertRaises(RuntimeError):bulk.ingest([record(7,link='https://vnexpress.net/new-1234568.html'),record(0,title='A changed offset')])
                self.assertEqual(before,bulk.frame().to_dicts())
                english=record(8,source='abcnews.com',link='https://abcnews.com/US/road-crash/story?id=12345')
                malformed=SimpleNamespace(topic='test',partition=0,offset=9,value=b'{invalid')
                self.assertEqual(reference.ingest([english,malformed]),bulk.ingest([english,malformed]))
                self.assertEqual(reference.frame().to_dicts(),bulk.frame().to_dicts())
            finally:reference.close();bulk.close()


if __name__=='__main__':unittest.main()
