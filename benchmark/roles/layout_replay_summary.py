"""Report matched checked storage replays separately from P1 compute trials."""
import argparse
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
from checked_trial import load_checked
from component_summary import require, summarize
from experiment import current, digest


def replay_pair(folder, state, jobs, index):
    pair = {}
    for backend in ('local', 'hdfs'):
        key = f'replay_{backend}_r{index}'
        spec = jobs[key]
        paths = []
        for name in (key, key + '_check'):
            step = state['steps'][name]
            require(step['status'] == 'passed', 'Missing successful validation')
            path = Path(step['evidence']['path']).resolve()
            require(path.is_relative_to(folder / 'runs') and digest(path) == step['evidence']['sha256'],
                    'Evidence moved or changed')
            paths.append(path)
        result, validation = paths
        require(result.name == 'result.json' and validation == result.with_name('worker_validation.json'),
                'Mismatched validation and result')
        r = load_checked(result.parent, state['source_sha256'])
        require(r['trial_id'] == result.parent.name and r['repetition'] == index
                and r['profile'] == 'P2-raw-layout-replay' and r['storage_backend'] == backend
                and r['replay_unchanged'] and r['input_rows'] == r['kafka_committed']
                and all(r[k] == v for k, v in spec['output']['expected'].items()), 'Wrong replay')
        args = spec['args']
        layout = r['layout']
        origin = args[args.index('--layout-trial') + 1]
        parent = (folder / 'layout_checks' / origin / 'layout_validation.json').resolve()
        require(parent.is_relative_to(folder / 'layout_checks') and layout['origin'] == origin
                and layout['report_sha256'] == args[args.index('--layout-sha256') + 1] == digest(parent),
                'Inconsistent layout provenance')
        proof = json.loads(parent.read_bytes())
        require(proof['status'] == 'passed' and proof['repetition'] == index
                and proof['candidate'] == layout['backend'] == backend
                and proof['input_rows'] == r['input_rows'] and proof['dataset_sha256'] == r['dataset_sha256']
                and all(proof[k] == layout[k] for k in ('logical_sha256', 'shard_rows', 'files', 'output_bytes')),
                'Snapshot does not match replay')
        total = layout['filesystem_setup_seconds'] + layout['verified_read_seconds'] + r['end_to_end_including_engine_setup_s']
        require(math.isclose(total, r['storage_and_pipeline_seconds']), 'Wrong timer scope')
        resources = result.with_name('resources.json')
        peaks = [row['cgroup_memory_peak'] for row in json.loads(resources.read_bytes())
                 if isinstance(row.get('cgroup_memory_peak'), int)]
        common = dict(dataset_sha256=r['dataset_sha256'], model=r['auxiliary_manifest_sha256'],
                      correctness=r['correctness'], logical=layout['logical_sha256'],
                      shard_rows=layout['shard_rows'], files=layout['files'], bytes=layout['output_bytes'],
                      runtime={k: v for k, v in r['runtime'].items() if k != 'container_hostname'},
                      harness={k: r['harness_sha256'][k] for k in
                               ('processor_backfill_trial.py', 'layout_replay.py', 'file_formats.py', 'raw_layout.py')})
        pair[backend] = dict(trial=r['trial_id'], layout=layout, repetition=index,
                             result_sha256=digest(result), checks_sha256=digest(validation),
                             resources_sha256=digest(resources), common=common,
                             metrics=dict(total_seconds=total, setup_s=layout['filesystem_setup_seconds'],
                                          read_s=layout['verified_read_seconds'],
                                          pipeline_s=r['end_to_end_including_engine_setup_s'],
                                          worker_pipeline_cpu_s=r['container_cpu_seconds_including_setup'],
                                          worker_lifetime_peak_bytes=max(peaks)))
    require(pair['local']['common'] == pair['hdfs']['common'], 'Unmatched inputs, outputs or environment')
    return pair


def run(folder, queue, rounds):
    require(Path(queue).name == queue and 0 <= rounds <= 5, 'Invalid queue or round')
    state = json.loads((folder / (queue + '.json')).read_bytes())
    plan = folder / (queue + '_plan.json')
    require(digest(plan) == state['plan_sha256'] and state['source_sha256'] ==
            json.loads((folder / 'checkpoints.json').read_bytes())['core_sha256'], 'Plan or core changed')
    jobs = {j['name']: j for j in json.loads(plan.read_bytes())['jobs']}
    smoke = replay_pair(folder, state, jobs, 0)
    pairs = [replay_pair(folder, state, jobs, index) for index in range(1, rounds + 1)]
    stats = {}
    if pairs:
        require(all(pair['local']['common'] == pairs[0]['local']['common'] for pair in pairs),
                'Changed inputs, environment or business counts between repetitions')
        require(len({v['layout']['origin'] for pair in pairs for v in pair.values()}) == rounds * 2,
                'Reused snapshot')
        for backend in ('local', 'hdfs'):
            stats[backend] = {key: summarize([pair[backend]['metrics'][key] for pair in pairs])
                              for key in pairs[0][backend]['metrics']}
    return dict(queue=queue, plan_sha256=state['plan_sha256'], core_sha256=state['source_sha256'],
                functional=smoke, pairs=pairs, stats=stats,
                scope='P2 frozen raw replay plus private A2 through publication. Excludes independent checks and '
                      'packaging. CPU covers worker pipeline only. Peak includes setup and replay validation.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--queue', required=True)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    summary = run(current(args.experiment).resolve(), args.queue, args.rounds)
    with args.output.open('x', encoding='utf8') as output:
        json.dump(summary, output, indent=2, allow_nan=False)
