from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from live_screen import screen


RULES = dict(min_repetitions=5, max_repetitions_if_noisy=10,
             min_primary_improvement_fraction=.15, max_secondary_regression_fraction=.10)


def samples(name, times):
    return [dict(trial=f'{name}-{i}', repetition=i, p95_seconds=t, freshness_gate_met=t <= 60,
                 processor_identity={'version': name}, cpu_seconds=10, cgroup_lifetime_peak_bytes=100,
                 visibility=dict(drain_after_last_send_s=10, peak_sent_not_yet_visible=10))
            for i, t in enumerate(times, 1)]


class LiveScreenTests(unittest.TestCase):
    def test_short_and_mixed_series_do_not_rank(self):
        base = samples('polars', [10]*5)
        rows = samples('spark', [5]*5)
        partial = screen(dict(polars=base, spark=rows[:-1]), RULES)
        self.assertEqual(partial['comparisons']['spark']['status'], 'awaiting_repetitions')
        rows[-1]['processor_identity'] = {'version': 'changed'}
        changed = screen(dict(polars=base, spark=rows), RULES)
        self.assertIsNone(changed['series']['spark']['p95_median_seconds'])
        self.assertNotIn('p95_gain', changed['comparisons']['spark'])

    def test_noisy_series_retains_slow_repetitions(self):
        report = screen(dict(polars=samples('polars', [10]*5),
                             spark=samples('spark', [3, 4, 5, 80, 100])), RULES)
        self.assertEqual(report['series']['spark']['freshness_failures'], ['spark-4', 'spark-5'])
        row = report['comparisons']['spark']
        self.assertTrue(row['interval_includes_zero'])
        self.assertFalse(row['primary_pass'])
        self.assertEqual(row['room_for_repetitions']['spark'], 5)

    def test_faster_worker_can_still_regress_on_drain_or_miss_memory(self):
        base = samples('polars', [10]*5)
        rows = samples('spark', [8]*5)
        for row in rows:
            row['visibility']['drain_after_last_send_s'] = 12
        rows[0]['cgroup_lifetime_peak_bytes'] = None
        comparison = screen(dict(polars=base, spark=rows), RULES)['comparisons']['spark']
        self.assertTrue(comparison['primary_pass'])
        self.assertFalse(comparison['secondary_pass'])
        self.assertIsNone(comparison['secondary_median_regression_fraction']['memory_peak_bytes'])

    def test_repeated_measurement_is_rejected(self):
        rows = samples('polars', [10]*5)
        with self.assertRaises(ValueError):
            screen(dict(polars=rows + rows[:1]), RULES)


class ExportTests(unittest.TestCase):
    def setUp(self):
        from export_w1 import export
        self.export = export
        self.plan = dict(jobs=[])
        self.report = dict(groups=[], excluded_trials=[], plan_sha256='p', queue_sha256='q',
                           comparison_protocol_sha256='s', target_seconds=60,
                           selection_status='pending', memory_scope='worker', scope='test')
        for mode in ('cold', 'warm'):
            group = dict(cohort=dict(cache=mode), candidates={})
            self.report['groups'].append(group)
            for name in ('polars', 'spark'):
                rows = samples(mode + name, [10, 90])
                group['candidates'][name] = dict(trials=rows)
                for row in rows:
                    row.update(messages_over_target=int(row['p95_seconds'] > 60), output_counts={'events': 8})
                    spec = dict(purpose='main-comparison', processor=name,
                                cache_profile=mode, repetition=row['repetition'])
                    self.plan['jobs'].append(dict(output=dict(expected=spec)))

    def test_only_balanced_prefix_can_be_exported(self):
        self.report['groups'][0]['candidates']['spark']['trials'].pop()
        first = self.export(self.report, self.plan, RULES, 1)
        self.assertEqual(len(first['trials']), 4)
        with self.assertRaises(ValueError):
            self.export(self.report, self.plan, RULES, 2)

    def test_reused_trial_across_modes(self):
        cold, warm = self.report['groups']
        warm['candidates']['spark']['trials'][0]['trial'] = cold['candidates']['spark']['trials'][0]['trial']
        with self.assertRaises(ValueError):
            self.export(self.report, self.plan, RULES, 2)

    def test_missing_resource_is_not_averaged_away(self):
        row = self.report['groups'][0]['candidates']['spark']['trials'][0]
        row['cpu_seconds'] = None
        result = self.export(self.report, self.plan, RULES, 2)
        self.assertIsNone(result['summaries']['cold']['spark']['median_cpu_s'])
        self.assertEqual(result['summaries']['cold']['spark']['passed_latency_trials'], 1)
        row['output_counts']['events'] += 1
        with self.assertRaises(ValueError):
            self.export(self.report, self.plan, RULES, 2)
