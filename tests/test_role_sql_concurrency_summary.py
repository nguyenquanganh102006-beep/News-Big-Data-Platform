import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from sql_concurrency_summary import CLIENTS, ENGINES, QUERIES, aggregate, verify_samples


class SqlConcurrencyTests(unittest.TestCase):
    def test_raw_evidence_required_for_each_quantile(self):
        raw = {k: list(range(50)) for k in QUERIES}
        metrics = {k: dict(samples=50, first_observed_s=0, p50_s=24, p95_s=46, p99_s=48)
                   for k in QUERIES}
        verify_samples(raw, metrics, 50)
        metrics['daily']['p95_s'] += 1
        with self.assertRaisesRegex(ValueError, 'Quantiles'):
            verify_samples(raw, metrics, 50)

    def test_incomplete_or_mixed_controls(self):
        metrics = {k: dict(p50_s=1, p95_s=2, p99_s=3) for k in QUERIES}
        trials = [dict(backend=b, clients=n, repetition=i, id=f'{b}-{n}-{i}', metrics=metrics,
                       control_sha256='same', commits=i, packs_per_s=10*i)
                  for b in ENGINES for n in CLIENTS for i in range(1, 6)]
        stats = aggregate(trials)
        self.assertEqual(stats['5']['duckdb']['packs_per_s'], 30)
        with self.assertRaisesRegex(ValueError, 'repeated'):
            aggregate(trials[:-1] + trials[:1])
        trials[-1]['control_sha256'] = 'other'
        with self.assertRaisesRegex(ValueError, 'Different queries'):
            aggregate(trials)

    def test_postgres_uses_binary_order_for_all_text_fields(self):
        from query_postgres import POSTGRES_DDL
        from query_pack import DDL
        self.assertGreater(DDL.count('VARCHAR'), 0)
        self.assertEqual(POSTGRES_DDL.count('VARCHAR COLLATE "C"'), DDL.count('VARCHAR'))
        self.assertEqual(POSTGRES_DDL.replace(' COLLATE "C"', ''), DDL)
