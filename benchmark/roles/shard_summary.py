"""Summarize the paired file-limit series, including the cost of small files."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
from component_summary import require, summarize
from experiment import current, digest
from shard_sweep import cases, validate


def run(folder, queue, rounds):
    require(Path(queue).name == queue and rounds > 0, 'Invalid round or queue')
    plan = folder / (queue + '_plan.json')
    state = json.loads((folder / (queue + '.json')).read_bytes())
    source = json.loads((folder / 'checkpoints.json').read_bytes())['core_sha256']
    require(source == state['source_sha256'] and digest(plan) == state['plan_sha256'], 'Plan or source changed')
    jobs = json.loads(plan.read_bytes())['jobs']
    require(rounds <= len(jobs), 'Too few planned measurements')
    trials, seen = [], set()
    config = None
    for i, job in enumerate(jobs[:rounds], 1):
        step = state['steps'][job['name']]
        require(step['status'] == 'passed', 'Incomplete round')
        path = Path(step['evidence']['path']).resolve()
        require(path.is_relative_to(folder / 'p2_checks') and digest(path) == step['evidence']['sha256'],
                'Changed parent evidence')
        parent = json.loads(path.read_bytes())
        require(parent['cleanup_exit_code'] == 0 and parent['core_sha256'] == source
                and all(parent[k] == v for k, v in job['output']['expected'].items()), 'Wrong parent evidence')
        args = job['args']
        dataset = args[args.index('--dataset') + 1]
        manifest = json.loads((folder / 'datasets' / dataset / 'manifest.json').read_bytes())
        seed = int(args[args.index('--seed') + 1])
        expected = cases(dataset, i, seed)
        require([x['name'] for x in parent['steps']] == [x['name'] for x in expected], 'Changed case order')
        reports, metrics = [], {}
        for entry in parent['steps']:
            p = Path(entry['report']).resolve()
            require(p.is_relative_to(folder / 'layout_checks') and digest(p) == entry['report_sha256']
                    and entry['exit_code'] == 0 and entry['status'] == 'passed', 'Invalid child evidence')
            row = json.loads(p.read_bytes())
            require(row['trial_id'] not in seen and row['status'] == 'passed' and row['dataset'] == dataset
                    and row['input_rows'] == manifest['rows'] and row['dataset_sha256'] == manifest['raw_sha256']
                    and row['core_sha256'] == source and row['production_pointer_unchanged']
                    and row['business_source_unchanged'], 'Repeated, failed or unmatched child')
            seen.add(row['trial_id'])
            name = f"layout_{row['candidate']}_{row['shard_rows']}"
            require(name == entry['name'], 'Wrong backend or file limit')
            settings = {k: row[k] for k in ('input_logical_sha256', 'dataset_sha256', 'runtime', 'cache_profile',
                                            'selected_month', 'selected_rows', 'parquet_options', 'input_rows')}
            settings.update(image=parent['image_id'], compose=parent['compose_sha256'],
                            sources={k: row['harness_sha256'][k] for k in
                                     ('shard_sweep.py', 'layout_trial.py', 'raw_layout.py', 'p2_component_lifecycle.py')})
            if config is None:
                config = settings
            require(settings == config, 'Mixed input or configuration')
            measurements = {k: row[k] for k in ('files', 'output_bytes')}
            measurements['month_files'] = len(row['pruning_proof']['opened'])
            for op in ('write', 'full_read', 'warm_full_read', 'month_projection_read'):
                measurements[op + '_s'] = row[op]['wall_seconds']
                measurements[op + '_cpu_s'] = row[op]['process_cpu_seconds']
            metrics[name] = measurements
            reports.append(row)
        require(validate(reports, i) == parent['files_by_limit'], 'Changed file totals')
        trials.append(dict(id=parent['id'], repetition=i, evidence=digest(path), measurements=metrics,
                           reports={s['name']: s['report_sha256'] for s in parent['steps']}))
    stats = {name: {k: summarize([t['measurements'][name][k] for t in trials]) for k in values}
             for name, values in trials[0]['measurements'].items()}
    return dict(queue=queue, source_sha256=source, plan_sha256=digest(plan), config=config, trials=trials,
                statistics=stats, scope='Component only. CPU is client process time. OS caches retained. '
                    'Write includes checksums and manifest commit. No end-to-end replay or architecture selection.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--queue', required=True)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = run(current(args.experiment).resolve(), args.queue, args.rounds)
    with args.output.open('x', encoding='utf8') as f:
        json.dump(report, f, indent=2, allow_nan=False)
