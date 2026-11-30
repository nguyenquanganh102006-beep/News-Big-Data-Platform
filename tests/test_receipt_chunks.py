from pathlib import Path
from tempfile import TemporaryDirectory
import json
import unittest

import duckdb
import polars as pl
from a2.projection import stream_projection
from config import MatchConfig


class ReceiptChunkTests(unittest.TestCase):
    def test_multiple_chunks_and_remainder_are_published(self):
        catalog=pl.DataFrame([dict(article_key=str(index),accident_label='not_accident',title=f'News {index}')
                              for index in range(2305)])
        with TemporaryDirectory() as directory:
            database=Path(directory)/'stream.duckdb'
            result=stream_projection({},catalog,database,MatchConfig(semantic_model=None))
            self.assertEqual(result['receipts'],2305)
            with duckdb.connect(str(database),read_only=True) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM stream_receipts').fetchone()[0],2305)
                raw=db.execute("SELECT raw_payload,status FROM stream_receipts WHERE article_key='2304'").fetchone()
                self.assertEqual(json.loads(raw[0])['title'],'News 2304')
                self.assertEqual(raw[1],'not_accident')


if __name__=='__main__':unittest.main()
