"""Descriptive W1 screening within a single runtime, driver and cache cohort."""
import math
from statistics import median

from processor_identity import stable
from role_screen import unpaired_gain


def series(rows, minimum):
    if len({row['trial'] for row in rows}) != len(rows):
        raise ValueError('Duplicate trial in W1 series')
    if len({row['repetition'] for row in rows}) != len(rows):
        raise ValueError('Duplicate repetition in W1 series')
    values = [row['p95_seconds'] for row in rows]
    if any(not math.isfinite(value) or value < 0 for value in values):
        raise ValueError('Invalid p95 value')
    same = stable(rows)
    return dict(count=len(rows), stable=same, enough=len(rows) >= minimum,
                p95_range_seconds=[min(values), max(values)] if same else None,
                p95_median_seconds=median(values) if same else None,
                freshness_failures=[row['trial'] for row in rows if not row['freshness_gate_met']])


def screen(candidates, rules):
    minimum = max(5, rules['min_repetitions'])
    stats = {name: series(rows, minimum) for name, rows in candidates.items()}
    base = candidates.get('polars', [])
    comparisons = {}
    for name, rows in candidates.items():
        if name == 'polars':
            continue
        result = comparisons[name] = {}
        if not base:
            result['status'] = 'missing_baseline'
            continue
        pair = [stats['polars'], stats[name]]
        if not all(row['stable'] for row in pair):
            result['status'] = 'mixed_processor_versions'
            continue
        if not all(row['enough'] for row in pair):
            result['status'] = 'awaiting_repetitions'
            continue
        gain = unpaired_gain([r['p95_seconds'] for r in base], [r['p95_seconds'] for r in rows])
        low, high = gain['unpaired_bootstrap_95_interval']
        result['p95_gain'] = gain
        result['primary_pass'] = gain['gain_fraction'] >= rules['min_primary_improvement_fraction'] and low > 0
        result['interval_includes_zero'] = low <= 0 <= high
        result['room_for_repetitions'] = {
            engine: max(0, rules['max_repetitions_if_noisy'] - stats[engine]['count'])
            for engine in ('polars', name)}
        regression = {}
        for metric, extract in (
            ('cpu_seconds', lambda r: r['cpu_seconds']),
            ('memory_peak_bytes', lambda r: r['cgroup_lifetime_peak_bytes']),
            ('drain_seconds', lambda r: r['visibility']['drain_after_last_send_s']),
            ('peak_waiting', lambda r: r['visibility']['peak_sent_not_yet_visible']),
        ):
            a, b = [list(map(extract, items)) for items in (base, rows)]
            if any(v is None or not math.isfinite(v) or v < 0 for v in a + b) or median(a) == 0:
                regression[metric] = None
            else:
                regression[metric] = median(b) / median(a) - 1
        result['secondary_median_regression_fraction'] = regression
        result['secondary_pass'] = all(v is not None and v <= rules['max_secondary_regression_fraction']
                                       + 1e-12 for v in regression.values())
        result['status'] = 'descriptive_only'
    return dict(series=stats, comparisons=comparisons,
                scope='W1 diagnostics only. Record each freshness miss separately. '
                      'CPU and lifetime peak cover the worker. Waiting includes publication. '
                      'Interrupted series require fresh finalist comparisons. No deployment decision.')
