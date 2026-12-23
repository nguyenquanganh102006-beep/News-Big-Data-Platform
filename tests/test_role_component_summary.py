from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from component_summary import FORMATS, LAYOUTS, summarize, validate_cases


class ComponentSummaryTests(unittest.TestCase):
    def setUp(self):
        self.restart = dict(before_id='node', after_id='node', clean_restart=True,
                            stopped_state_observed=True, before_started_at='a', after_started_at='b')
        self.data = {}
        for name in FORMATS + LAYOUTS:
            r = self.data[name] = dict(candidate=name.split('_')[1], input_rows=2, input_logical_sha256='x',
                                       cache_profile='first')
            if name in FORMATS:
                r.update(all_values_and_nulls_preserved=True, output_logical_sha256='x',
                         compression='none for all candidates', files=1, output_bytes=20,
                         file_inventory=[dict(bytes=20)], logical_schema=['source'], projection=['source'])
            else:
                r.update(logical_sha256='x', all_values_nulls_and_replay_order_preserved=True,
                         files=2, parquet_options={}, shard_rows=1, selected_month='2026-01', selected_rows=1,
                         full_read_proof=dict(opened=['month=2026-01/a', 'month=2026-02/b']),
                         pruning_proof=dict(opened=['month=2026-01/a']), pruning_excludes_other_month_files=True)
        self.data['hdfs_restart_read'] = dict(input_rows=2, all_bytes_values_nulls_order_preserved=True,
                                              output_logical_sha256='x', files_verified=2)
        self.data['delta'] = dict(limit=0, rows=2, append_retry_idempotent=True, old_versions_preserved=True,
                                  all_raw_values_checked=True, initial_version=0, appended_version=1, current_version=2)

    def test_valid(self):
        self.assertEqual(validate_cases(self.data, self.restart, 2), 'x')
        stats = summarize([8, 2, 1, 3, 7])
        self.assertEqual((stats['p50'], stats['p95'], stats['p99']), (3, 8, 8))

    def test_changed_content_or_settings(self):
        for key, value in [('output_logical_sha256', 'changed'), ('compression', 'snappy'),
                           ('projection', ['link']), ('output_bytes', 21)]:
            with self.subTest(key=key):
                r = dict(self.data['format_avro'], **{key: value})
                with self.assertRaises(ValueError):
                    validate_cases(dict(self.data, format_avro=r), self.restart, 2)

    def test_wrong_month_even_if_both_adapters_agree(self):
        for name in LAYOUTS:
            self.data[name]['pruning_proof']['opened'] = ['month=2026-02/b']
        with self.assertRaisesRegex(ValueError, 'monthly pruning'):
            validate_cases(self.data, self.restart, 2)

    def test_no_restart(self):
        self.restart['after_started_at'] = self.restart['before_started_at']
        with self.assertRaisesRegex(ValueError, 'DataNode'):
            validate_cases(self.data, self.restart, 2)

    def test_missing_file_after_restart(self):
        self.data['hdfs_restart_read']['files_verified'] = 1
        with self.assertRaisesRegex(ValueError, 'HDFS recovery'):
            validate_cases(self.data, self.restart, 2)

    def test_duplicate_delta_commit(self):
        self.data['delta']['current_version'] = 3
        with self.assertRaisesRegex(ValueError, 'Delta history'):
            validate_cases(self.data, self.restart, 2)
