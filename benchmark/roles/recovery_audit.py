"""Reconcile owner crash archives and update gates against one Polars control."""
import argparse
import json
from pathlib import Path
import sys
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
from experiment import current, digest

UPDATES = ('initial', 'same_url_update', 'late_article', 'retraction_removes_old_gold',
           'stale_capture_ignored', 'same_offsets_replayed', 'obsolete_version_rebuild')
POINTS = ('none', 'after_journal', 'after_silver', 'before_publish', 'after_publish')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def audit_case(name, case, engine, recovery, supervision, marker, rows):
    require(case['passed'] and case['recovered_processor'] == recovery['processor'] == engine,
            'Recovered processor mismatch')
    require(supervision == case['process_supervision'], 'Supervision differs from archive')
    crash = name != 'none'
    owners = {'recovery_owner', 'crashed_owner'} if crash else {'recovery_owner'}
    require(set(supervision) == owners, 'Missing owner evidence')
    for owner in supervision.values():
        require(owner['remaining_live_members'] == [] and owner['remaining_observed_descendants'] == [],
                'Live descendants after owner cleanup')
    expected = dict(articles=rows, messages=rows, quarantined=0)
    if crash:
        # The original Polars marker predates per-adapter execution counters.
        require(marker.get('processor', 'polars') == engine and marker['point'] == name
                and marker['committed'] == 0 and marker['revision'] == rows
                and marker['counts'] == expected, 'Invalid pre-restart evidence')
        for mode in ('canonical', 'provisional'):
            comparison = case['checks'][mode]
            require(comparison['passed'] and not comparison['different_sections']
                    and not comparison['differences'], 'Gold mismatch')
    outcome = recovery['outcome']
    require(outcome['counts'] == expected and outcome['kafka_committed'] == recovery['revision'] == rows,
            'Journal counts, revision or consumer offset mismatch')
    consumed = dict(received=rows, inserted=0 if crash else rows, replayed=rows if crash else 0,
                    updated=0, unchanged=0, quarantined=0)
    require(outcome['consumed'] == consumed, 'Unexpected inserts or replay count')
    if engine != 'polars':
        before = len(marker['processor_calls']) if crash else 0
        after = len(recovery['processor_calls'])
        require(before + after > 0 and case['processor_execution'] ==
                dict(before_crash_calls=before, recovery_calls=after), 'Missing processor call evidence')
    return dict(consumed=consumed, committed=rows, revision=rows,
                processor_execution=case.get('processor_execution'))


def audit(folder, queue, engine, kind, source):
    state = json.loads((folder / (queue + '.json')).read_bytes())
    require(state['source_sha256'] == source and
            digest(folder / (queue + '_plan.json')) == state['plan_sha256'], 'Changed plan or core')
    step = state['steps'][kind + '_' + engine]
    require(step['status'] == 'passed', 'Gate not passed')
    proof = Path(step['evidence']['path']).resolve()
    require(proof.is_relative_to(folder / (kind + '_checks')) and digest(proof) == step['evidence']['sha256'],
            'Invalid report path or hash')
    report = json.loads(proof.read_bytes())
    require(report['processor'] == engine and report['status'] == 'passed' and
            report['production_pointer_unchanged'] and report['business_source_unchanged'] and
            report['source_sha256' if kind == 'update' else 'core_sha256'] == source, 'Invalid gate')
    meta = json.loads(proof.with_name('artifact_archive.json').read_bytes())
    archive = (folder / meta['archive_relative_to_experiment']).resolve()
    require(archive.is_relative_to(folder / 'exports') and digest(archive) == meta['sha256'], 'Invalid archive')
    cases = report['cases']
    points = UPDATES if kind == 'update' else POINTS
    require(set(cases) == set(points) and all(c['passed'] for c in cases.values()), 'Incomplete cases')
    evidence = dict(queue=queue, plan_sha256=state['plan_sha256'], report_sha256=digest(proof),
                    archive_sha256=meta['sha256'], trial=report['id'])
    with ZipFile(archive) as z:
        require(len(z.namelist()) == len(set(z.namelist())), 'Duplicate archive member')
        require(json.loads(z.read(proof.name)) == report, 'Archive report mismatch')
        if kind == 'update':
            return cases, evidence
        evidence['restarts'] = {}
        for point in points:
            def load(file):
                return json.loads(z.read(point + '/' + file + '.json'))
            require(load('settings')['processor'] == engine, 'Wrong configured processor')
            evidence['restarts'][point] = audit_case(
                point, cases[point], engine, load('recovery'), load('supervision'),
                load('fault_marker') if point != 'none' else None, 500)
    return dict(dataset=report['dataset_sha256'], checks={k: v['checks'] for k, v in cases.items()}), evidence


def run(folder, queues):
    source = json.loads((folder / 'checkpoints.json').read_bytes())['core_sha256']
    result = dict(source_sha256=source, experiment=folder.name, processors={},
                  scope='Update cases and single-owner process exits only. No broker or power failure claim.')
    reference = {}
    for engine, queue in queues.items():
        require(Path(queue).name == queue, 'Invalid queue')
        entry = result['processors'][engine] = {}
        for kind in ('update', 'fault'):
            facts, entry[kind] = audit(folder, queue, engine, kind, source)
            if engine == 'polars':
                reference[kind] = facts
            require(facts == reference[kind], f'{engine} {kind} differs from Polars evidence')
    result['reference'] = reference
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--control-queue', required=True)
    parser.add_argument('--sdk-queue', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    queues = dict.fromkeys(('polars', 'spark', 'structured', 'flink', 'hadoop'), args.control_queue)
    queues.update(dict.fromkeys(('storm', 'kafkastreams'), args.sdk_queue))
    result = run(current(args.experiment).resolve(), queues)
    with args.output.open('x', encoding='utf8') as handle:
        json.dump(result, handle, indent=2, allow_nan=False)
