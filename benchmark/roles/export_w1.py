"""Export checked, balanced W1 rounds without pooling engines across drivers."""
import argparse
import json
from pathlib import Path
from statistics import median

from live_comparison_summary import run
from experiment import current, digest
from live_screen import screen


def resource_median(rows, key):
    values = [row[key] for row in rows]
    return None if None in values else median(values)


def export(report, plan, rules, rounds):
    if report['excluded_trials'] or rounds < 1:
        raise ValueError('Excluded trials or invalid round count')
    expected = set()
    for job in plan['jobs']:
        spec = job['output']['expected']
        if spec.get('purpose') == 'main-comparison' and spec['repetition'] <= rounds:
            key = (spec['cache_profile'], spec['processor'], spec['repetition'])
            if key in expected:
                raise ValueError('Repeated planned trial')
            expected.add(key)
    engines = {key[1] for key in expected}
    repetitions = range(1, rounds + 1)
    if 'polars' not in engines or len(engines) < 2 or expected != {
        (mode, name, i) for mode in ('cold', 'warm') for name in engines for i in repetitions
    }:
        raise ValueError('Unbalanced W1 plan')
    result = {key: report[key] for key in (
        'plan_sha256', 'queue_sha256', 'comparison_protocol_sha256', 'target_seconds',
        'selection_status', 'memory_scope', 'scope')}
    trials, screens, summaries = [], {}, {}
    for group in report['groups']:
        mode = group['cohort']['cache']
        if mode in screens or set(group['candidates']) != engines:
            raise ValueError('Missing processor or mixed runtime')
        data = {}
        summaries[mode] = {}
        for name, entry in sorted(group['candidates'].items()):
            rows = [row for row in entry['trials'] if row['repetition'] <= rounds]
            data[name] = rows
            if not rows:
                raise ValueError('Missing trials')
            for row in rows:
                key = (mode, name, row['repetition'])
                if key not in expected:
                    raise ValueError('Unexpected or repeated trial')
                expected.remove(key)
                trials.append(dict(processor=name, cache=mode, **row))
            summaries[mode][name] = dict(
                median_p95_s=median(row['p95_seconds'] for row in rows),
                median_cpu_s=resource_median(rows, 'cpu_seconds'),
                median_worker_peak_bytes=resource_median(rows, 'cgroup_lifetime_peak_bytes'),
                median_drain_s=median(row['visibility']['drain_after_last_send_s'] for row in rows),
                late_messages=sum(row['messages_over_target'] for row in rows),
                passed_latency_trials=sum(row['freshness_gate_met'] for row in rows))
        screens[mode] = screen(data, rules)
        if not all(entry['stable'] for entry in screens[mode]['series'].values()):
            raise ValueError('Mixed processor versions')
    if expected or len({row['trial'] for row in trials}) != len(trials):
        raise ValueError('Incomplete or reused trial')
    if len({json.dumps(row['output_counts'], sort_keys=True) for row in trials}) != 1:
        raise ValueError('Business counts differ')
    return dict(result, rounds=rounds, trials=trials, screens=screens, summaries=summaries)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--queue', required=True)
    parser.add_argument('--rounds', required=True, type=int)
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError('Verification requires Python assertions')
    folder = current(args.experiment)
    report = json.loads(run(args).read_text())
    plan = folder / (args.queue + '_plan.json')
    protocol = folder / 'comparison_protocol_v1.json'
    if digest(plan) != report['plan_sha256'] or digest(protocol) != report['comparison_protocol_sha256']:
        raise ValueError('Protocol or plan changed')
    data = export(report, json.loads(plan.read_text()), json.loads(protocol.read_text())['selection'], args.rounds)
    data.update(experiment=folder.name, queue=args.queue,
                source_sha256=json.loads((folder / 'checkpoints.json').read_text())['core_sha256'])
    payload = json.dumps(data, indent=2, allow_nan=False)
    with args.output.open('x', encoding='utf8') as handle:
        handle.write(payload + '\n')
    print(json.dumps(data['summaries']))


if __name__ == '__main__':
    main()
