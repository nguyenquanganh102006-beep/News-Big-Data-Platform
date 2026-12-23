"""Paired local and HDFS measurements at fixed Parquet file row limits."""
import random

LIMITS = (256, 2048, 16384)
BACKENDS = ('local', 'hdfs')


def cases(dataset, repetition, seed):
    if repetition < 1:
        raise ValueError('A positive round number is required')
    jobs = []
    for backend in BACKENDS:
        for limit in LIMITS:
            jobs.append(dict(name=f'layout_{backend}_{limit}', script='layout_trial.py',
                             args=['--dataset', dataset, '--backend', backend, '--shard-rows', str(limit)],
                             directory='layout_checks', report='layout_validation.json'))
    random.Random(seed + repetition).shuffle(jobs)
    return jobs


def validate(reports, repetition):
    expected = {(backend, limit) for backend in BACKENDS for limit in LIMITS}
    if len(reports) != len(expected):
        raise ValueError('Missing measurements')
    by_key = {(r['candidate'], r['shard_rows']): r for r in reports}
    if set(by_key) != expected:
        raise ValueError('Missing or repeated size/backend pair')
    reference = reports[0]
    common = ('dataset_sha256', 'input_logical_sha256', 'input_rows', 'selected_month', 'selected_rows',
              'parquet_options', 'cache_profile', 'runtime', 'write_timer_scope')
    for r in reports:
        if any(r[k] != reference[k] for k in common) or r['repetition'] != repetition:
            raise ValueError('Unmatched input, reader settings or round')
        if (not r['all_values_nulls_and_replay_order_preserved'] or r['logical_sha256'] != r['input_logical_sha256']
                or not r['pruning_excludes_other_month_files']):
            raise ValueError('Data or partition check failed')
        opened = r['full_read_proof']['opened']
        projected = r['pruning_proof']['opened']
        selected = [path for path in opened if path.startswith('month=' + r['selected_month'] + '/')]
        if (len(set(opened)) != r['files'] or len(opened) != r['files']
                or sorted(projected) != sorted(selected) or not 0 < len(projected) < len(opened)):
            raise ValueError('File selection inconsistent with manifest')
    for limit in LIMITS:
        a, b = [by_key[backend, limit] for backend in BACKENDS]
        for key in ('full_read_proof', 'pruning_proof', 'files', 'output_bytes'):
            if a[key] != b[key]:
                raise ValueError('Local and HDFS physical layouts differ')
    file_counts = [by_key['local', limit]['files'] for limit in LIMITS]
    if not file_counts[0] > file_counts[1] > file_counts[2]:
        raise ValueError('Dataset did not exercise three different file counts')
    return dict(zip(map(str, LIMITS), file_counts))
