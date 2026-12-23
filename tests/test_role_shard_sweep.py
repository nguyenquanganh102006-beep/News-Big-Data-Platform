import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from shard_sweep import BACKENDS, LIMITS, cases, validate


def example():
    rows = []
    for backend in BACKENDS:
        for n, limit in zip((6, 4, 2), LIMITS):
            paths = ['month=2026-01/a'] + [f'month=2026-02/{i}' for i in range(n - 1)]
            rows.append(dict(candidate=backend, shard_rows=limit, repetition=1,
                             dataset_sha256='r', input_logical_sha256='d', input_rows=50000,
                             selected_month='2026-01', selected_rows=100, logical_sha256='d',
                             parquet_options={}, cache_profile='default', runtime={}, write_timer_scope='write',
                             all_values_nulls_and_replay_order_preserved=True, pruning_excludes_other_month_files=True,
                             full_read_proof=dict(opened=paths), pruning_proof=dict(opened=paths[:1]),
                             files=n, output_bytes=1000 + n))
    return rows


class ShardSweepTests(unittest.TestCase):
    def test_balanced_and_reproducible(self):
        jobs = cases('data', 1, 11)
        self.assertEqual(jobs, cases('data', 1, 11))
        self.assertNotEqual(jobs, cases('data', 2, 11))
        self.assertEqual({j['name'] for j in jobs}, {f'layout_{b}_{n}' for b in BACKENDS for n in LIMITS})
        self.assertEqual(validate(example(), 1), {'256': 6, '2048': 4, '16384': 2})

    def test_duplicate_pair(self):
        data = example()
        data[-1] = data[0]
        with self.assertRaisesRegex(ValueError, 'size/backend'):
            validate(data, 1)

    def test_noncomparable_physical_results(self):
        data = example()
        data[1]['output_bytes'] += 1
        with self.assertRaisesRegex(ValueError, 'physical layouts'):
            validate(data, 1)

    def test_inconsistent_payload_or_round(self):
        for key, value in [('logical_sha256', 'changed'), ('repetition', 4), ('selected_rows', 99)]:
            data = example()
            data[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate(data, 1)
