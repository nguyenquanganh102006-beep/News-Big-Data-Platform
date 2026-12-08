from pathlib import Path
import sys
import tempfile
import unittest

import duckdb

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from serving_snapshot import export_duckdb
from serving_duckdb import restore,validate


class ServingDuckDB(unittest.TestCase):
    def fixture(self,root):
        source=root/'source.duckdb'
        with duckdb.connect(str(source)) as db:
            db.execute('CREATE TABLE canonical_events(id BIGINT,body VARCHAR,payload JSON,urls VARCHAR[],ts TIMESTAMPTZ,deaths INTEGER)')
            db.execute("INSERT INTO canonical_events VALUES (1,?,JSON 'null',?,TIMESTAMPTZ '2026-12-02 10:00:00+07',NULL),(2,'',NULL,NULL,NULL,0)",
                       ['English\u2029Tiếng Việt',['https://example/a',None]])
            db.execute('CREATE VIEW canonical_summary AS SELECT deaths,count(*) AS events FROM canonical_events GROUP BY deaths')
        export_duckdb(source,root/'fixture','canonical_')
        return root/'fixture'

    def test_all_facts_roundtrip_and_changed_target_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);fixture=self.fixture(root);target=root/'target.duckdb'
            report=restore(fixture,target)
            self.assertEqual(report['objects'],{'canonical_events':2,'canonical_summary':2})
            with duckdb.connect(str(target)) as db:db.execute('UPDATE canonical_events SET deaths=0 WHERE deaths IS NULL')
            with self.assertRaises(ValueError):validate(fixture,target)
            with self.assertRaises(FileExistsError):restore(fixture,target)

    def test_corrupt_input_rejected_before_target_created(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);fixture=self.fixture(root);target=root/'target.duckdb'
            (fixture/'canonical_events.jsonl').write_text('[]\n',encoding='utf-8')
            with self.assertRaises(ValueError):restore(fixture,target)
            self.assertFalse(target.exists())


if __name__=='__main__':unittest.main()
