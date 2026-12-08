from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import duckdb
import polars as pl
from benchmark.roles.experiment import sample_keys,representative_keys
from benchmark.roles.baseline import validate_outputs


class RoleBenchmarkTests(unittest.TestCase):
    def test_smoke_sampling_is_deterministic_without_duplicates_and_not_first_prefix(self):
        frame=pl.DataFrame({'article_key':[str(i) for i in range(100)],'accident_label':['accident']*20+['uncertain']*40+['not_accident']*40})
        sample=sample_keys(frame,50,20261201)
        self.assertEqual(sample,sample_keys(frame,50,20261201))
        self.assertEqual(len(sample),len(set(sample)))
        self.assertGreaterEqual(sum(int(k)<20 for k in sample),10)
        self.assertNotEqual(sample,frame['article_key'].head(50).to_list())
        with self.assertRaises(ValueError):sample_keys(frame,101,1)

    def test_false_balanced_review_count_is_rejected(self):
        with TemporaryDirectory() as tmp:
            catalog=pl.DataFrame({'article_key':['a','b'],'accident_label':['accident']*2,'is_duplicate':[False]*2})
            files=[]
            for prefix in ('canonical_','provisional_'):
                path=Path(tmp)/(prefix+'.duckdb');files.append(path)
                with duckdb.connect(str(path)) as c:
                    c.execute(f'CREATE TABLE {prefix}articles(article_key VARCHAR)')
                    c.execute(f"INSERT INTO {prefix}articles VALUES ('a'),('b')")
                    c.execute(f'CREATE TABLE {prefix}event_articles(article_key VARCHAR,event_id VARCHAR)')
                    c.execute(f"INSERT INTO {prefix}event_articles VALUES ('a','e')")
                    c.execute(f'CREATE TABLE {prefix}match_reviews(article_key VARCHAR,status VARCHAR)')
                    c.execute(f"INSERT INTO {prefix}match_reviews VALUES ('b','pending')")
                    c.execute(f'CREATE TABLE {prefix}events(event_id VARCHAR)')
                    c.execute(f"INSERT INTO {prefix}events VALUES ('e')")
            self.assertTrue(validate_outputs(catalog,['a','b'],*files)['unique_assignments'])
            with duckdb.connect(str(files[0])) as c:c.execute("UPDATE canonical_match_reviews SET article_key='a'")
            with self.assertRaises(AssertionError):validate_outputs(catalog,['a','b'],*files)

    def test_representative_sample_preserves_language_label_proportions(self):
        frame=pl.DataFrame({'article_key':[str(i) for i in range(100)],'language':['en']*80+['vi']*20,'accident_label':['not_accident']*70+['accident']*10+['uncertain']*20})
        keys=representative_keys(frame,20,12)
        selected=frame.filter(pl.col('article_key').is_in(keys))
        self.assertEqual(len(keys),20)
        self.assertEqual(selected.filter(pl.col('language')=='vi').height,4)
        self.assertEqual(selected.filter(pl.col('accident_label')=='accident').height,2)

