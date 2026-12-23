"""Audit archived SQL trials and summarize latency per query and client count."""
import argparse
import hashlib
import json
import math
from pathlib import Path
from statistics import median
import sys
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'src'))
from experiment import current, digest

ENGINES = ('duckdb', 'postgresql')
CLIENTS = (1, 5, 10)
QUERIES = ('overview', 'daily', 'monthly', 'countries', 'localities', 'source_evidence',
           'event_evidence', 'pending_review_status')


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify_samples(latencies, metrics, count):
    require(set(latencies) == set(metrics) == set(QUERIES), 'Incomplete query pack')
    for name, samples in latencies.items():
        require(len(samples) == count and all(math.isfinite(x) and x >= 0 for x in samples),
                'Invalid timing samples')
        ordered = sorted(samples)
        expected = dict(samples=count, first_observed_s=samples[0])
        for percent in (50, 95, 99):
            expected[f'p{percent}_s'] = ordered[int((count - 1) * (percent / 100))]
        require(metrics[name] == expected, 'Quantiles differ from recorded samples')


def check_trial(folder, lifecycle, row):
    path = Path(row['report']).resolve()
    require(path.is_relative_to(folder / 'query_checks') and digest(path) == row['sha256'], 'Stale report')
    trial = json.loads(path.read_bytes())
    require(trial['status'] == 'passed' and trial['id'] == path.parent.name
            and trial['source_sha256'] == lifecycle['core_sha256']
            and trial['source_database_sha256'] == lifecycle['source_database_sha256']
            and trial['source_database_unchanged'] and trial['production_pointer_unchanged']
            and trial['business_source_unchanged'], 'Invalid source or preservation guard')
    require(all(trial[k] == row[k] for k in ('clients', 'backend', 'repetition'))
            and trial['rounds'] == lifecycle['rounds'] == 50 and trial['writes']
            and trial['writes_during_reads'] > 0 and trial['duration_seconds'] > 0, 'Unmatched workload')
    if row['backend'] == 'postgresql':
        require(trial['independent_duckdb_query_control'], 'Missing independent query control')
    meta = json.loads(path.with_name('artifact_archive.json').read_bytes())
    archive = (folder / meta['archive_relative_to_experiment']).resolve()
    require(archive.is_relative_to(folder / 'exports') and digest(archive) == meta['sha256'], 'Changed archive')
    with ZipFile(archive) as z:
        require(len(z.namelist()) == len(set(z.namelist())) and json.loads(z.read(path.name)) == trial,
                'Archive and host evidence disagree')
        raw = z.read('query_latencies.json')
        require(hashlib.sha256(raw).hexdigest() == trial['query_latencies_sha256'], 'Changed raw latencies')
        count = trial['clients'] * trial['rounds']
        verify_samples(json.loads(raw), trial['query_metrics'], count)
        pack = json.loads(z.read('query_pack.json'))
        answers = json.loads(z.read('expected_query_results.json'))
        require(set(pack) == set(QUERIES) and set(answers) == {'0', '1'}
                and all(set(v) == set(QUERIES) for v in answers.values())
                and answers['0'] != answers['1'], 'Invalid query controls')
    control = json.dumps([pack, answers, trial['setup']['rows']], sort_keys=True).encode()
    return dict(id=trial['id'], report_sha256=row['sha256'], archive_sha256=meta['sha256'],
                control_sha256=hashlib.sha256(control).hexdigest(), clients=row['clients'], backend=row['backend'],
                repetition=row['repetition'], metrics=trial['query_metrics'], commits=trial['writes_during_reads'],
                reader_span_s=trial['duration_seconds'], packs_per_s=count / trial['duration_seconds'])


def aggregate(trials):
    require(len({r['control_sha256'] for r in trials}) == 1, 'Different queries, rows or expected answers')
    keys = {(r['clients'], r['backend'], r['repetition']) for r in trials}
    expected = {(n, engine, i) for n in CLIENTS for engine in ENGINES for i in range(1, 6)}
    require(keys == expected and len(trials) == len({r['id'] for r in trials}) == len(expected),
            'Missing or repeated measurements')
    stats = {}
    for clients in CLIENTS:
        group = stats[str(clients)] = {}
        for engine in ENGINES:
            rows = [r for r in trials if r['clients'] == clients and r['backend'] == engine]
            times = {q: {p: median(r['metrics'][q][p] for r in rows)
                         for p in ('p50_s', 'p95_s', 'p99_s')} for q in QUERIES}
            group[engine] = dict(query_medians=times, packs_per_s=median(r['packs_per_s'] for r in rows),
                                 commits_during_reads=sum(r['commits'] for r in rows))
    return stats


def run(folder, queue):
    require(Path(queue).name == queue, 'Invalid queue name')
    state = json.loads((folder / (queue + '.json')).read_bytes())
    step = state['steps']['sql_query_concurrency_n5']
    require(step['status'] == 'passed' and digest(folder / (queue + '_plan.json')) == state['plan_sha256'],
            'Incomplete or changed queue')
    evidence = step['evidence']
    path = Path(evidence['path']).resolve()
    require(path.is_relative_to(folder / 'serving_checks') and digest(path) == evidence['sha256'], 'Invalid lifecycle')
    lifecycle = json.loads(path.read_bytes())
    require(lifecycle['status'] == 'passed' and lifecycle['core_sha256'] == state['source_sha256']
            and lifecycle['cleanup_exit_code'] == 0 and lifecycle['baseline_image_unchanged']
            and lifecycle['production_pointer_unchanged'] and lifecycle['business_source_unchanged'],
            'Failed lifecycle guards')
    trials = [check_trial(folder, lifecycle, row) for row in lifecycle['completed']]
    return dict(queue=queue, lifecycle_sha256=digest(path), source_sha256=state['source_sha256'],
                scope=lifecycle['scope'], resources=lifecycle['resources'], trials=trials, statistics=aggregate(trials),
                query_samples=sum(m['samples'] for r in trials for m in r['metrics'].values()),
                note='Medians of five trial percentiles. Pack throughput includes client-side validation. '
                     'Concurrent synthetic commits vary by engine. No deployment decision.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--queue', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    result = run(current(args.experiment).resolve(), args.queue)
    with args.output.open('x', encoding='utf8') as output:
        json.dump(result, output, indent=2, allow_nan=False)
