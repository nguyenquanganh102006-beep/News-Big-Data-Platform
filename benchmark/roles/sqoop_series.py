"""Run and validate an isolated N5 Sqoop transfer series, preserving each log."""
import argparse
import json
import math
from pathlib import Path
import re
import shutil
import subprocess
import sys
from statistics import median
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'src'))
from a2.config import atomic_json
from experiment import current, core_fingerprint, digest
from p2_component_lifecycle import check_build, image_id

SERVICES = ['namenode', 'datanode', 'serving-postgres']
IMAGES = ['news-role-worker:roles-hdfs-v1', 'postgres:16.6-bookworm', 'news-role-worker:roles-sqoop-v1']
FILES = ('compose_hadoop.yaml', 'compose_serving.yaml', 'compose_sqoop.yaml')
COMPOSE = ['docker', 'compose'] + [x for file in FILES for x in ('-f', 'benchmark/roles/' + file)] + [
    '--profile', 'workers', '--profile', 'serving']


def require(ok, message):
    if not ok:
        raise ValueError(message)


def verify(path, manifest, source, repetition):
    report = json.loads(path.read_bytes())
    require(report['status'] == 'passed' and report['core_sha256'] == source
            and report['business_source_unchanged'] and report['production_pointer_unchanged']
            and report['repetition'] == repetition and report['dataset_sha256'] == manifest['raw_sha256'],
            'Invalid Sqoop validation')
    count = manifest['rows']
    require(report['input_rows'] == report['output_rows'] == count and report['schema_equal']
            and report['hdfs_bytes'] > 0, 'Wrong count or SQL schema')
    require(all(report[k] == report['logical_sha256'] for k in ('input_verified', 'hdfs_verified', 'export_verified')),
            'Logical digest mismatch')
    jobs = {}
    for direction, verb in [('import', 'Retrieved'), ('export', 'Exported')]:
        log = path.with_name(direction + '.log')
        result = report[direction]
        require(digest(log) == result['log_sha256'], 'Transfer log changed')
        text = log.read_text(encoding='utf8')
        successful = set(re.findall(r'Job (job_local\d+_\d+) completed successfully', text))
        require(len(successful) == 1 and f'{verb} {count} records.' in text, 'Missing completed Sqoop job')
        require(result['seconds'] > 0 and math.isclose(result['rows_per_s'], count / result['seconds'])
                and math.isclose(result['hdfs_bytes_per_s'], report['hdfs_bytes'] / result['seconds']),
                'Invalid throughput')
        jobs[direction] = successful.pop()
    return dict(jobs=jobs, validation_sha256=digest(path), **{k: report[k] for k in (
        'trial_id', 'repetition', 'import', 'export', 'logical_sha256', 'hdfs_bytes', 'column_map')})


def run(args):
    folder = current(args.experiment).resolve()
    require(Path(args.dataset).name == args.dataset, 'Invalid dataset')
    source = json.loads((folder / 'checkpoints.json').read_bytes())['core_sha256']
    require(source == core_fingerprint(), 'Business source changed')
    check_build(folder, args.build_queue)
    manifest = json.loads((folder / 'datasets' / args.dataset / 'manifest.json').read_bytes())
    pointer = ROOT / 'data_artifacts/dashboard_current.json'
    pointer_sha = digest(pointer)
    images = {k: image_id(k) for k in IMAGES}
    sources = {name: digest(Path(__file__).parent / name) for name in
               (*FILES, 'sqoop_series.py', 'sqoop_probe.py', 'Dockerfile.sqoop', 'file_formats.py')}
    require(not subprocess.check_output(['docker', 'ps', '--filter',
            'label=com.docker.compose.project=news-role-benchmark', '--format', '{{.Names}}']).strip(),
            'Another benchmark service is active')
    target = folder / 'utility_checks' / ('P2-sqoop-series-' + uuid4().hex)
    target.mkdir()
    output = target / 'sqoop_series.json'
    report = dict(status='running', candidate='sqoop-1.4.7', core_sha256=source, dataset=args.dataset,
                  dataset_sha256=manifest['raw_sha256'], rows=manifest['rows'], images=images,
                  source_files=sources, trials=[], ranking_eligible=False,
                  scope='Local MapReduce single mapper. PostgreSQL to HDFS and back. '
                        'One tagged Base64 field per text column, SQL nulls preserved. '
                        'Times include Java and code generation. Exclude setup, decoding and verification.')
    atomic_json(output, report)
    with (target / 'lifecycle.log').open('xb') as log:
        def compose(*options):
            subprocess.run(COMPOSE + list(options), cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                           check=True, timeout=2100)
        try:
            compose('up', '-d', '--wait', '--wait-timeout', '240', *SERVICES)
            for service in SERVICES:
                info = json.loads(subprocess.check_output(['docker', 'inspect', 'news-role-benchmark-' + service + '-1']))[0]
                require(info['Config']['Labels']['com.docker.compose.project'] == 'news-role-benchmark'
                        and info['Config']['Labels']['com.docker.compose.service'] == service
                        and info['Image'] == images[info['Config']['Image']] and not info['HostConfig']['PortBindings'],
                        'Unexpected benchmark service or host port')
            for i in range(1, 6):
                require(shutil.disk_usage(folder).free >= 8 * 1024**3, 'Low disk space')
                require(all(digest(Path(__file__).parent / k) == v for k, v in sources.items())
                        and image_id(IMAGES[-1]) == images[IMAGES[-1]], 'Changed Sqoop harness')
                def proofs():
                    return set((folder / 'utility_checks').glob('P2-sqoop-*/sqoop_validation.json'))
                before = proofs()
                compose('run', '--rm', '-T', '--no-deps', '--name', 'news-role-benchmark-worker-sqoop-' + uuid4().hex[:8],
                        'sqoop-worker', 'python', 'benchmark/roles/sqoop_probe.py', '--experiment',
                        '/project/data_artifacts/architecture_benchmark/' + folder.name,
                        '--dataset', args.dataset, '--repetition', str(i))
                path, = proofs() - before
                trial = verify(path, manifest, source, i)
                if report['trials']:
                    first = report['trials'][0]
                    require(all(first[k] == trial[k] for k in ('logical_sha256', 'column_map', 'hdfs_bytes')),
                            'Inconsistent payload across rounds')
                report['trials'].append(trial)
                atomic_json(output, report)
                print(i, trial['trial_id'], trial['import']['seconds'], trial['export']['seconds'], flush=True)
            report['medians'] = {direction: {k: median(row[direction][k] for row in report['trials'])
                                  for k in ('seconds', 'rows_per_s', 'hdfs_bytes_per_s')}
                                 for direction in ('import', 'export')}
            report['status'] = 'passed'
        except BaseException as error:
            report.update(status='failed', error=repr(error))
            raise
        finally:
            code = subprocess.run(COMPOSE + ['stop', '--timeout', '20', *reversed(SERVICES)], cwd=ROOT,
                                  stdout=log, stderr=subprocess.STDOUT).returncode
            report.update(cleanup_exit_code=code, production_pointer_unchanged=digest(pointer) == pointer_sha,
                          business_source_unchanged=source == core_fingerprint())
            if code or not report['production_pointer_unchanged'] or not report['business_source_unchanged']:
                report['status'] = 'invalid'
            atomic_json(output, report)
    require(report['status'] == 'passed', 'Series invalid')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--build-queue', required=True)
    parser.add_argument('--dataset', required=True)
    run(parser.parse_args())
