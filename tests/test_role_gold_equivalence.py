"""Guard architecture comparisons against equal-count but different Gold."""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
import duckdb
import polars as pl
from benchmark.roles.event_equivalence import compare_gold
from benchmark.roles.gold_reference import align_optional_cache_columns


class GoldEquivalenceTests(unittest.TestCase):
    def test_only_absent_all_null_body_cache_metadata_can_be_aligned(self):
        reference = pl.DataFrame({'article_key': ['a'], 'country': ['VN']})
        null_metadata = reference.with_columns(pl.lit(None, dtype=pl.String).alias('body_fetch_status'))
        aligned, columns = align_optional_cache_columns(reference, null_metadata)
        self.assertEqual(columns, {'added': ['body_fetch_status'], 'removed': []})
        self.assertEqual(aligned.to_dicts(), null_metadata.to_dicts())
        aligned, columns = align_optional_cache_columns(null_metadata, reference)
        self.assertEqual(columns, {'added': [], 'removed': ['body_fetch_status']})
        self.assertEqual(aligned.to_dicts(), reference.to_dicts())
        with self.assertRaises(AssertionError):
            align_optional_cache_columns(reference, reference.with_columns(pl.lit('downloaded').alias('body_fetch_status')))
        with self.assertRaises(AssertionError):
            align_optional_cache_columns(reference, reference.with_columns(pl.lit(None).alias('invented_fact')))
        with self.assertRaises(AssertionError):
            align_optional_cache_columns(reference.with_columns(pl.lit('downloaded').alias('body_fetch_status')), reference)

    def make(self, path, event_id, member='article-a', fatalities=None):
        with duckdb.connect(str(path)) as connection:
            connection.execute('CREATE TABLE canonical_events(event_id VARCHAR, article_count INTEGER, total_fatalities INTEGER, created_at TIMESTAMP)')
            connection.execute('INSERT INTO canonical_events VALUES (?,1,?,current_timestamp)', [event_id, fatalities])
            connection.execute('CREATE TABLE canonical_event_articles(article_key VARCHAR, event_id VARCHAR, decision VARCHAR, assigned_at TIMESTAMP)')
            connection.execute("INSERT INTO canonical_event_articles VALUES (?,?,'new_event',current_timestamp)", [member, event_id])
            connection.execute('CREATE TABLE canonical_match_reviews(review_id VARCHAR,article_key VARCHAR,input_fingerprint VARCHAR,decision_details JSON,created_at TIMESTAMP)')
            connection.execute('INSERT INTO canonical_match_reviews VALUES (?,?,?,?,current_timestamp)',
                               [event_id+'-review', 'pending-b', 'fp', '{"candidate":"'+event_id+'"}'])

    def test_generated_ids_and_run_timestamps_do_not_change_semantics(self):
        with TemporaryDirectory() as directory:
            left, right = [Path(directory)/name for name in ('left.duckdb', 'right.duckdb')]
            self.make(left, 'run-one')
            self.make(right, 'run-two')
            self.assertTrue(compare_gold(left, right, 'canonical_')['passed'])

    def test_same_counts_but_different_members_are_not_equivalent(self):
        with TemporaryDirectory() as directory:
            left, right = [Path(directory)/name for name in ('left.duckdb', 'right.duckdb')]
            self.make(left, 'e1')
            self.make(right, 'e2', member='wrong-article')
            self.assertFalse(compare_gold(left, right, 'canonical_')['passed'])

    def test_unknown_casualties_are_not_zero(self):
        with TemporaryDirectory() as directory:
            left, right = [Path(directory)/name for name in ('left.duckdb', 'right.duckdb')]
            self.make(left, 'e1')
            self.make(right, 'e2', fatalities=0)
            report = compare_gold(left, right, 'canonical_')
            self.assertFalse(report['passed'])
            self.assertIn('events', report['different_sections'])
