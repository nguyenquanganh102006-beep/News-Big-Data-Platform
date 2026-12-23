"""PostgreSQL -> HDFS -> PostgreSQL via Sqoop local MapReduce, single mapper."""
import argparse
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'src'))
import pyarrow as pa
import pyarrow.parquet as pq
from a2.config import atomic_json
from experiment import current, core_fingerprint, digest, freeze_harness
from file_formats import logical_digest


def encode(value):
    return None if value is None else 'S' + base64.b64encode(value.encode('utf8')).decode('ascii')


def decode(value):
    if value is None:
        return None
    if not value.startswith('S'):
        raise ValueError('Invalid field marker')
    return base64.b64decode(value[1:], validate=True).decode('utf8')


def check_rows(rows, original):
    restored = [None] * original.num_rows
    for ordinal, *fields in rows:
        if (not 0 <= ordinal < len(restored) or restored[ordinal] is not None
                or len(fields) != original.num_columns):
            raise ValueError('Invalid ordinal, duplicate or wrong column count')
        restored[ordinal] = dict(zip(original.column_names, map(decode, fields)))
    if None in restored:
        raise ValueError('Incomplete rows')
    table = pa.Table.from_pylist(restored, schema=original.schema)
    if not table.equals(original):
        raise ValueError('Raw value changed in transit')
    return logical_digest(table)


def transfer(work, target, direction, table, hdfs, secret):
    command = ['java', '-Xmx1536m', '-cp', '/opt/role-sqoop/*:' + os.environ['CLASSPATH'],
               'org.apache.sqoop.Sqoop', direction, '-Dmapreduce.framework.name=local',
               '-Dmapreduce.jobtracker.address=local', '--connect', 'jdbc:postgresql://serving-postgres/role_serving',
               '--username', 'role_serving', '--password-file', secret.as_uri(), '--table', table,
               '--num-mappers', '1', '--outdir', str(work), '--bindir', str(work)]
    if direction == 'import':
        command.extend(['--target-dir', hdfs, '--fields-terminated-by', r'\t', '--null-string', 'N'])
    else:
        command.extend(['--export-dir', hdfs, '--input-fields-terminated-by', r'\t', '--input-null-string', 'N'])
    log = target / (direction + '.log')
    with log.open('xb') as stream:
        start = time.perf_counter()
        response = subprocess.run(command, cwd=work, stdout=stream, stderr=subprocess.STDOUT, timeout=900)
        duration = time.perf_counter() - start
    if response.returncode:
        raise RuntimeError(f'Sqoop {direction} failed, inspect {log}')
    return dict(seconds=duration, log_sha256=digest(log))


def run(args):
    import psycopg
    import pyarrow.fs as fs
    experiment = current(args.experiment).resolve()
    if Path(args.dataset).name != args.dataset:
        raise ValueError('Invalid dataset')
    folder = experiment / 'datasets' / args.dataset
    manifest = json.loads((folder / 'manifest.json').read_bytes())
    source = json.loads((experiment / 'checkpoints.json').read_bytes())['core_sha256']
    assert digest(folder / 'raw.parquet') == manifest['raw_sha256'] and core_fingerprint() == source
    pointer = ROOT / 'data_artifacts/dashboard_current.json'
    pointer_hash = digest(pointer)
    raw = pq.read_table(folder / 'raw.parquet')
    assert raw.num_rows == manifest['rows'] and raw.num_rows > 0
    expected = logical_digest(raw)
    token = uuid4().hex
    name = 'P2-sqoop-' + token
    target = experiment / 'utility_checks' / name
    target.mkdir(parents=True, exist_ok=False)
    work = Path('/work') / experiment.name / name
    work.mkdir(parents=True, exist_ok=False)
    path = '/role-benchmark/' + experiment.name + '/' + name
    input_table, output_table = 'sq_src_' + token, 'sq_dst_' + token
    fields = ['field_' + str(i) for i in range(raw.num_columns)]
    ddl = '(row_number_id BIGINT PRIMARY KEY,' + ','.join(col + ' TEXT' for col in fields) + ')'
    report = dict(trial_id=name, status='running', candidate='sqoop-1.4.7', core_sha256=source,
                  dataset=args.dataset, dataset_sha256=manifest['raw_sha256'], input_rows=raw.num_rows,
                  repetition=args.repetition, logical_sha256=expected, hdfs_path=path,
                  column_map=dict(zip(fields, raw.column_names)), harness_sha256=freeze_harness(target),
                  scope='Sqoop local MapReduce, one mapper. One nullable Base64 UTF-8 field per raw column, '
                        'N for SQL NULL. Timed calls include Java startup and code generation, exclude setup and verification.')
    secret = work / 'jdbc-password'
    password = 'role_benchmark_local_only'
    try:
        with secret.open('x') as f:
            os.chmod(secret, 0o600)
            f.write(password)
        with psycopg.connect(host='serving-postgres', user='role_serving', dbname='role_serving',
                             password=password, connect_timeout=15) as db:
            for table in (input_table, output_table):
                db.execute('CREATE TABLE ' + table + ddl)
            with db.cursor().copy('COPY ' + input_table + ' FROM STDIN') as copy:
                for i, row in enumerate(raw.to_pylist()):
                    copy.write_row((i, *(encode(row[k]) for k in raw.column_names)))
            db.commit()
            report['input_verified'] = check_rows(db.execute('SELECT * FROM ' + input_table), raw)
            db.commit()
            hdfs = 'hdfs://namenode:8020' + path
            report['import'] = transfer(work, target, 'import', input_table, hdfs, secret)
            storage = fs.HadoopFileSystem('namenode', 8020, user='root', replication=1)
            files = [f for f in storage.get_file_info(fs.FileSelector(path)) if Path(f.path).name.startswith('part-')]
            if not files:
                raise ValueError('Missing HDFS part files')
            report['hdfs_bytes'] = sum(f.size for f in files)
            def records():
                for part in files:
                    with storage.open_input_file(part.path) as stream:
                        for line in stream.read().decode('ascii').splitlines():
                            ordinal, *values = line.split('\t')
                            yield (int(ordinal), *(None if x == 'N' else x for x in values))
            report['hdfs_verified'] = check_rows(records(), raw)
            report['export'] = transfer(work, target, 'export', output_table, hdfs, secret)
            for table in (input_table, output_table):
                columns = db.execute("SELECT column_name,data_type,is_nullable FROM information_schema.columns "
                                     "WHERE table_schema='public' AND table_name=%s ORDER BY ordinal_position",
                                     (table,)).fetchall()
                assert columns == [('row_number_id', 'bigint', 'NO')] + [(k, 'text', 'YES') for k in fields]
            report['schema_equal'] = True
            report['export_verified'] = check_rows(db.execute('SELECT * FROM ' + output_table), raw)
            report['output_rows'] = db.execute('SELECT count(*) FROM ' + output_table).fetchone()[0]
            for direction in ('import', 'export'):
                result = report[direction]
                result.update(rows_per_s=raw.num_rows / result['seconds'],
                              hdfs_bytes_per_s=report['hdfs_bytes'] / result['seconds'])
            report['status'] = 'passed'
    except BaseException as exc:
        report.update(status='failed', error=repr(exc))
        raise
    finally:
        secret.unlink(missing_ok=True)
        report['business_source_unchanged'] = core_fingerprint() == source
        report['production_pointer_unchanged'] = digest(pointer) == pointer_hash
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:
            report['status'] = 'invalid'
        atomic_json(target / 'sqoop_validation.json', report)
        print(name, report['status'], flush=True)
    assert report['status'] == 'passed'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--dataset', required=True)
    parser.add_argument('--repetition', type=int, default=0)
    run(parser.parse_args())
