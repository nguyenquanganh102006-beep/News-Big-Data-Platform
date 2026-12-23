"""Check cold SDK backfill rounds against their own interleaved Polars control."""
import argparse
import json
import math
from pathlib import Path
from statistics import median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
from checked_trial import load_checked
from experiment import current, digest
from processor_identity import identity
from role_screen import unpaired_gain

ENGINES = ('polars', 'storm', 'kafkastreams')


def require(ok, message):
    if not ok:
        raise ValueError(message)


def receipts(result, jar):
    engine = result['candidate']
    if engine == 'polars':
        require(not result.get('engine_jobs') and not jar, 'Unexpected external Polars job')
        return []
    require(engine in ENGINES and jar and result['engine_jar_sha256'] == jar, 'Unpinned SDK')
    jobs = result['engine_jobs']
    dirty = [call['dirty'] for call in result['processor_calls'] if call['dirty']]
    require(dirty == [job['rows'] for job in jobs] and sum(dirty) == result['input_rows'],
            'SDK row coverage differs from cold backfill')
    identifiers = []
    for job in jobs:
        proof = job['engine_proof']
        require(job['jar_sha256'] == jar and job['python_worker_pids'], 'Missing kernel evidence')
        count = job['partitions']
        require(count > 0 and count == proof['parallelism'], 'Unexpected partition count')
        if engine == 'storm':
            token = proof['topology']
            require(proof['mode'] == 'LocalCluster' and token.startswith('role-')
                    and proof['acknowledged_partitions'] == count, 'Incomplete Storm acknowledgements')
        else:
            token = proof['application_id']
            require(token.startswith('role-sdk-') and proof['input_topic'] == token + '-in'
                    and proof['output_topic'] == token + '-out'
                    and proof['committed_partition_results'] == count, 'Incomplete Kafka Streams commits')
        identifiers.append(token)
    return identifiers


def evidence(folder, step):
    require(step['status'] == 'passed', 'Step has not passed')
    proof = step['evidence']
    path = Path(proof['path']).resolve()
    require(path.is_relative_to(folder) and digest(path) == proof['sha256'], 'Evidence changed')
    return path


def pinned_jar(folder, spec, source):
    references = spec.get('jar_from_queue', {})
    if not references:
        return None
    ref, = references.values()
    state = json.loads((folder / ref['queue']).read_bytes())
    require(state['source_sha256'] == source and state['phase'] == 'gate_queue_complete_remaining_plan_pending',
            'Missing completed build')
    path = evidence(folder.parent / 'tools', state['steps'][ref['step']])
    build = json.loads(path.read_bytes())
    jar = Path(build['jar']).resolve()
    require(jar.parent == path.parent and digest(jar) == build['jar_sha256'], 'Build JAR changed')
    return build['jar_sha256']


def compare(rows, rules):
    stats = {}
    for engine in ENGINES:
        items = [row for row in rows if row['engine'] == engine]
        stats[engine] = {}
        for key in ('wall_s', 'cpu_s', 'peak_bytes'):
            values = [row[key] for row in items]
            require(all(isinstance(v, (int, float)) and math.isfinite(v) and v > 0 for v in values),
                    'Missing or invalid resource measurement')
            stats[engine][key] = median(values)
    comparisons = {}
    if len(rows) >= len(ENGINES) * max(5, rules['min_repetitions']):
        base = [r['wall_s'] for r in rows if r['engine'] == 'polars']
        for name in ENGINES[1:]:
            gain = unpaired_gain(base, [r['wall_s'] for r in rows if r['engine'] == name])
            low, high = gain['unpaired_bootstrap_95_interval']
            changes = {k: stats[name][k] / stats['polars'][k] - 1 for k in ('cpu_s', 'peak_bytes')}
            comparisons[name] = dict(wall_gain=gain, secondary_regression=changes,
                interval_includes_zero=low <= 0 <= high,
                primary_pass=low > 0 and gain['gain_fraction'] >= rules['min_primary_improvement_fraction'],
                secondary_pass=max(changes.values()) <= rules['max_secondary_regression_fraction'] + 1e-12)
    return stats, comparisons


def run(folder, queue, size, rounds):
    require(Path(queue).name == queue and rounds > 0, 'Invalid queue or repetition count')
    state = json.loads((folder / (queue + '.json')).read_bytes())
    source = json.loads((folder / 'checkpoints.json').read_bytes())['core_sha256']
    plan = folder / (queue + '_plan.json')
    require(state['plan_sha256'] == digest(plan) and source == state['source_sha256'], 'Changed source or plan')
    specs = {job['name']: job for job in json.loads(plan.read_bytes())['jobs']}
    protocol = folder / 'comparison_protocol_v1.json'
    rules = json.loads(protocol.read_bytes())['selection']
    rows, seen, versions, jars = [], set(), {}, {}
    shared = None
    for repetition in range(1, rounds + 1):
        for engine in ENGINES:
            name = f'bulk_{engine}_{size}_r{repetition}'
            spec = specs[name]
            trial, check = (evidence(folder / 'runs', state['steps'][key]) for key in (name, name + '_check'))
            require(trial.name == 'result.json' and check == trial.with_name('worker_validation.json'),
                    'Mismatched trial and validation')
            result = load_checked(trial.parent, source)
            require(result['trial_id'] == trial.parent.name and result['candidate'] == engine
                    and result['repetition'] == repetition and result['purpose'] == 'main-backfill'
                    and result['profile'] == 'actual-Runtime-closed-watermark'
                    and result['cache_profile'] == 'cold' and result['replay_unchanged']
                    and result['kafka_committed'] == result['input_rows'] == size
                    and result['comparison_protocol_sha256'] == digest(protocol)
                    and all(result.get(k) == v for k, v in spec['output']['expected'].items()),
                    'Trial outside requested plan')
            manifest = folder / 'datasets' / result['workload'] / 'manifest.json'
            require(json.loads(manifest.read_bytes())['raw_sha256'] == result['dataset_sha256'], 'Wrong dataset')
            driver = result['driver_file']
            cohort = dict(dataset=result['dataset_sha256'], models=result['auxiliary_manifest_sha256'],
                runtime={k: v for k, v in result['runtime'].items() if k != 'container_hostname'},
                harness={k: result['harness_sha256'][k] for k in
                         (driver, 'bulk_trial.py', 'baseline.py', 'artifact_io.py', 'auxiliary.py')},
                correctness=result['correctness'])
            if shared is None:
                shared = cohort
            require(shared == cohort, 'Mixed environment, data, harness or business counts')
            version = identity(dict(result, processor=engine))
            require(versions.setdefault(engine, version) == version, 'Mixed processor versions')
            if engine not in jars:
                jars[engine] = pinned_jar(folder, spec, source)
            require(spec.get('jar_from_queue') == specs[f'bulk_{engine}_{size}_r1'].get('jar_from_queue'),
                    'Build reference changed')
            tokens = receipts(result, jars[engine])
            for token in [result['trial_id'], *tokens]:
                require(token not in seen, 'Reused trial or SDK job')
                seen.add(token)
            resources = trial.with_name('resources.json')
            peaks = [v['cgroup_memory_peak'] for v in json.loads(resources.read_bytes())
                     if isinstance(v.get('cgroup_memory_peak'), int)]
            rows.append(dict(engine=engine, repetition=repetition, trial=result['trial_id'], sdk_jobs=tokens,
                wall_s=result['end_to_end_including_engine_setup_s'], cpu_s=result['container_cpu_seconds_including_setup'],
                peak_bytes=max(peaks, default=None), result_sha256=digest(trial), validation_sha256=digest(check),
                resources_sha256=digest(resources), finished_at=result['finished_at']))
    stats, comparisons = compare(rows, rules)
    return dict(queue=queue, plan_sha256=state['plan_sha256'], source_sha256=source, rounds=rounds, size=size,
                protocol_sha256=digest(protocol), cohort=shared, versions=versions, trials=rows,
                medians=stats, comparisons=comparisons, ranking_eligible=False,
                scope='Cold W2 only. Worker CPU includes setup. Lifetime memory peak includes replay. No role selection.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--queue', required=True)
    parser.add_argument('--rounds', type=int, required=True)
    parser.add_argument('--size', type=int, choices=(10000, 50000), required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report = run(current(args.experiment).resolve(), args.queue, args.size, args.rounds)
    with args.output.open('x', encoding='utf8') as handle:
        json.dump(report, handle, indent=2, allow_nan=False)
