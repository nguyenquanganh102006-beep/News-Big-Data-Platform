"""Verified P2 component timings. No end-to-end replay or deployment claim."""
import argparse
import json
import math
from pathlib import Path
import statistics
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
from experiment import current, digest

FORMATS = ('format_parquet', 'format_avro', 'format_orc')
LAYOUTS = ('layout_local', 'layout_hdfs')
CASES = (*FORMATS, *LAYOUTS, 'hdfs_restart_read', 'delta')
SOURCES = ('p2_component_lifecycle.py', 'file_formats.py', 'format_trial.py', 'layout_trial.py',
           'raw_layout.py', 'hdfs_recovery_probe.py', 'delta_probe.py')


def require(value, detail):
    if not value:
        raise ValueError(detail)


def validate_cases(reports, restart, rows):
    require(set(reports) == set(CASES), 'Incomplete P2 round')
    logical = reports['format_parquet']['input_logical_sha256']
    for name in FORMATS + LAYOUTS:
        r = reports[name]
        require(r['candidate'] == name.split('_')[1] and r['input_rows'] == rows
                and r['input_logical_sha256'] == logical, 'Different input or adapter')
        if name in FORMATS:
            require(r['all_values_and_nulls_preserved'] and r['output_logical_sha256'] == logical
                    and r['compression'] == 'none for all candidates', 'Format mismatch')
            require(r['files'] == len(r['file_inventory'])
                    and r['output_bytes'] == sum(f['bytes'] for f in r['file_inventory']), 'File inventory mismatch')
            for key in ('logical_schema', 'projection', 'files', 'cache_profile'):
                require(r[key] == reports['format_parquet'][key], 'Different format settings')
        else:
            require(r['logical_sha256'] == logical and r['all_values_nulls_and_replay_order_preserved'],
                    'Layout changed raw records')
            for key in ('files', 'parquet_options', 'shard_rows', 'selected_month', 'selected_rows',
                        'full_read_proof', 'pruning_proof', 'cache_profile'):
                require(r[key] == reports['layout_local'][key], 'Different layout settings')
            opened = set(r['full_read_proof']['opened'])
            subset = set(r['pruning_proof']['opened'])
            require(len(opened) == r['files'] and subset and subset < opened
                    and subset == {f for f in opened if f.startswith('month=' + r['selected_month'] + '/')}
                    and r['pruning_excludes_other_month_files'], 'Invalid monthly pruning')
    require(restart['before_id'] == restart['after_id'] and restart['clean_restart']
            and restart['stopped_state_observed'] and restart['before_started_at'] != restart['after_started_at'],
            'Unproven DataNode restart')
    recovery = reports['hdfs_restart_read']
    require(recovery['input_rows'] == rows and recovery['all_bytes_values_nulls_order_preserved']
            and recovery['output_logical_sha256'] == logical
            and recovery['files_verified'] == reports['layout_hdfs']['files'], 'Incomplete HDFS recovery')
    delta = reports['delta']
    require(delta['limit'] == 0 and delta['rows'] == rows and delta['append_retry_idempotent']
            and delta['old_versions_preserved'] and delta['all_raw_values_checked']
            and [delta[k] for k in ('initial_version', 'appended_version', 'current_version')] == [0, 1, 2],
            'Incomplete Delta history or duplicate commit')
    return logical


def load_round(folder, path, source, manifest, dataset, repetition):
    r = json.loads(path.read_bytes())
    require(r['status'] == 'passed' and r['dataset'] == dataset and r['repetition'] == repetition
            and r['cleanup_exit_code'] == 0 and r['core_sha256'] == source and r['baseline_image_unchanged']
            and r['business_source_unchanged'] and r['production_pointer_unchanged'], 'Invalid round')
    require(len(r['steps']) == len(CASES) and [s['name'] for s in r['steps']] == r['case_order'],
            'Incomplete step order')
    reports, hashes = {}, {}
    for step in r['steps']:
        child = Path(step['report']).resolve()
        require(child.is_relative_to(folder) and step['status'] == 'passed' and step['exit_code'] == 0
                and digest(child) == step['report_sha256'], 'Unverified component report')
        item = json.loads(child.read_bytes())
        require(item['status'] == 'passed' and item['core_sha256'] == source and item['dataset'] == dataset
                and item['dataset_sha256'] == manifest['raw_sha256'] and item['business_source_unchanged']
                and item.get('production_pointer_unchanged', True), 'Different component source or data')
        reports[step['name']] = item
        hashes[step['name']] = step['report_sha256']
    require(reports['hdfs_restart_read']['origin_report_sha256'] == hashes['layout_hdfs'],
            'Restart was checked on another HDFS layout')
    logical = validate_cases(reports, r['datanode_restart'], manifest['rows'])
    config = {k: r[k] for k in ('dataset', 'image_id', 'build_proof_sha256', 'compose_sha256', 'order_seed')}
    config.update(logical_sha256=logical, sources={k: r['harness_sha256'][k] for k in SOURCES},
                  projection=reports['format_parquet']['projection'], compression=reports['format_parquet']['compression'],
                  parquet_options=reports['layout_local']['parquet_options'], month=reports['layout_local']['selected_month'],
                  selected_rows=reports['layout_local']['selected_rows'], shard_rows=reports['layout_local']['shard_rows'])
    metrics = {}
    for name in FORMATS + LAYOUTS:
        item = reports[name]
        projection = 'projection_read' if name in FORMATS else 'month_projection_read'
        measurements = {k: item[k] for k in ('files', 'output_bytes')}
        for action in ('write', 'full_read', 'warm_full_read', projection):
            measurements[action + '_s'] = item[action]['wall_seconds']
            measurements[action + '_cpu_s'] = item[action]['process_cpu_seconds']
        metrics[name] = measurements
    metrics['delta'] = reports['delta']['timings_seconds']
    return config, dict(id=r['id'], repetition=repetition, order=r['case_order'], evidence=hashes,
                        round_sha256=digest(path), metrics=metrics)


def summarize(values):
    require(values and all(math.isfinite(x) and x >= 0 for x in values), 'Invalid P2 metrics')
    ordered = sorted(values)
    return dict(n=len(values), p50=statistics.median(values), p95=ordered[math.ceil(.95 * len(values)) - 1],
                p99=ordered[math.ceil(.99 * len(values)) - 1], minimum=ordered[0], maximum=ordered[-1])


def run(folder, queue, rounds):
    require(Path(queue).name == queue and rounds > 0, 'Invalid queue or rounds')
    plan = folder / (queue + '_plan.json')
    state = json.loads((folder / (queue + '.json')).read_bytes())
    source = json.loads((folder / 'checkpoints.json').read_bytes())['core_sha256']
    require(state['source_sha256'] == source and state['plan_sha256'] == digest(plan), 'Plan or core changed')
    jobs = json.loads(plan.read_bytes())['jobs']
    require(rounds <= len(jobs), 'Too few planned rounds')
    results, seen = [], set()
    for i, job in enumerate(jobs[:rounds], 1):
        expected = job['output']['expected']
        require(expected['repetition'] == i, 'Invalid repetition')
        dataset = expected['dataset']
        manifest = json.loads((folder / 'datasets' / dataset / 'manifest.json').read_bytes())
        step = state['steps'][job['name']]
        require(step['status'] == 'passed', 'Round not finished')
        path = Path(step['evidence']['path']).resolve()
        require(path.is_relative_to(folder / 'p2_checks') and digest(path) == step['evidence']['sha256'],
                'Round evidence changed')
        config, result = load_round(folder, path, source, manifest, dataset, i)
        if not results:
            shared = config
        require(config == shared and result['id'] not in seen, 'Mixed settings or reused round')
        seen.add(result['id'])
        results.append(result)
    stats = {name: {key: summarize([row['metrics'][name][key] for row in results]) for key in metrics}
             for name, metrics in results[0]['metrics'].items()}
    return dict(queue=queue, plan_sha256=state['plan_sha256'], source_sha256=source, rows=manifest['rows'],
                dataset_sha256=manifest['raw_sha256'], config=shared, trials=results, statistics=stats,
                scope='Isolated component timings. OS cache retained. CPU covers client process only. '
                      'Nearest-rank p95/p99 equal the maximum for five trials. No full pipeline decision.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--queue', required=True)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = run(current(args.experiment).resolve(), args.queue, args.rounds)
    with args.output.open('x', encoding='utf8') as file:
        json.dump(report, file, indent=2, allow_nan=False)
