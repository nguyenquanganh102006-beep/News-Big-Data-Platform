"""Isolated own CouchDB functional lifecycle, after the P3 SQL controls."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys
from uuid import uuid4

import psutil

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current, core_fingerprint, digest, freeze_harness
from hadoop_image_build import BASE, EXPECTED_BASE

COMPOSE = ['docker', 'compose', '-f', 'benchmark/roles/compose.yaml',
    '-f', 'benchmark/roles/compose_couchdb.yaml', '--profile', 'workers', '--profile', 'serving']
SERVICE = 'serving-couchdb'


def image_id(name):
    return subprocess.check_output(['docker', 'image', 'inspect', name, '--format', '{{.Id}}'], text=True).strip()


def run(args):
    experiment = current(args.experiment).resolve()
    assert Path(args.origin).name == args.origin
    ancestors = {process.pid for process in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        state = json.loads(marker.read_text())
        if not isinstance(state, dict) or not state.get('pid_creation'):
            continue
        try:
            process = psutil.Process(state['pid'])
            if process.pid not in ancestors and process.create_time() == state['pid_creation']:
                if 'benchmark/roles/gate_queue.py' in ' '.join(process.cmdline()).replace('\\', '/'):
                    raise RuntimeError('Another measured queue remains live')
        except psutil.NoSuchProcess:
            pass
    assert not subprocess.check_output(['docker', 'ps', '--filter',
        'name=news-role-benchmark-worker', '--format', '{{.Names}}'], text=True).strip()
    assert shutil.disk_usage(experiment).free >= 8 * 1024 ** 3
    assert image_id(BASE) == EXPECTED_BASE
    source = json.loads((experiment / 'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint() == source
    name = 'P3-couchdb-service-' + datetime.now(timezone.utc).strftime('%H%M%S') + '-' + uuid4().hex[:6]
    target = experiment / 'serving_checks' / name
    target.mkdir(parents=True, exist_ok=False)
    pointer = ROOT / 'data_artifacts/dashboard_current.json'
    pointer_sha = digest(pointer)
    report = {'trial_id': name, 'status': 'running', 'candidate': 'couchdb-fact-lifecycle',
        'core_sha256': source, 'harness_sha256': freeze_harness(target),
        'compose_sha256': digest(ROOT / 'benchmark/roles/compose_couchdb.yaml'),
        'scope': 'Own single-node CouchDB typed facts and generation-CAS functional gates; not W6, native aggregation, live writer or P3 selection'}
    atomic_json(target / 'service_validation.json', report)
    with (target / 'lifecycle.log').open('w', encoding='utf-8') as log:
        try:
            up = subprocess.run(COMPOSE + ['up', '-d', '--wait', '--wait-timeout', '180', SERVICE],
                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            assert up.returncode == 0, 'Private CouchDB did not become ready'
            details = json.loads(subprocess.check_output(
                ['docker', 'inspect', 'news-role-benchmark-serving-couchdb-1'], text=True))[0]
            assert details['Config']['Labels']['com.docker.compose.project'] == 'news-role-benchmark'
            assert details['Config']['Labels']['com.docker.compose.service'] == SERVICE
            assert details['State']['Running'] and details['Config']['Image'] == 'couchdb:3.4.2'
            assert not details['HostConfig'].get('PortBindings')
            report['service'] = {'id': details['Id'], 'image_id': details['Image'],
                'memory_limit': details['HostConfig']['Memory'], 'nano_cpus': details['HostConfig']['NanoCpus']}
            before = set((experiment / 'serving_checks').glob('*/couchdb_validation.json'))
            container = 'news-role-benchmark-worker-couchdb-facts-' + uuid4().hex[:8]
            report['worker_container'] = container
            code = subprocess.run(COMPOSE + ['run', '-T', '--rm', '--no-deps', '--name', container,
                'worker', 'python', 'benchmark/roles/couchdb_fact_probe.py', '--experiment',
                '/project/data_artifacts/architecture_benchmark/' + experiment.name, '--origin', args.origin],
                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT).returncode
            assert code == 0, 'CouchDB fact probe failed; inspect lifecycle.log'
            found = set((experiment / 'serving_checks').glob('*/couchdb_validation.json')) - before
            assert len(found) == 1
            proof = found.pop()
            value = json.loads(proof.read_text())
            assert value['status'] == 'passed' and value['core_sha256'] == source
            assert value['business_source_unchanged'] and value['production_pointer_unchanged']
            assert set(value['modes']) == {'canonical', 'provisional'}
            assert all(value['synthetic'][key] for key in ('separate_reader', 'stale_publication_rejected',
                'bulk_partial_failure_observed', 'incomplete_generation_hidden', 'old_generation_still_readable'))
            report.update(status='passed', worker_report=str(proof), worker_report_sha256=digest(proof))
        except BaseException as error:
            report.update(status='failed', error=repr(error))
            raise
        finally:
            subprocess.run(COMPOSE + ['logs', '--no-color', '--tail', '100', SERVICE],
                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            stopped = subprocess.run(COMPOSE + ['stop', '--timeout', '20', SERVICE],
                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            report['cleanup_exit_code'] = stopped.returncode
            report['baseline_image_unchanged'] = image_id(BASE) == EXPECTED_BASE
            report['business_source_unchanged'] = core_fingerprint() == source
            report['production_pointer_unchanged'] = digest(pointer) == pointer_sha
            if stopped.returncode or not all(report[key] for key in (
                    'baseline_image_unchanged', 'business_source_unchanged', 'production_pointer_unchanged')):
                report['status'] = 'invalid'
            report['finished_at'] = datetime.now(timezone.utc).isoformat()
            atomic_json(target / 'service_validation.json', report)
    assert report['status'] == 'passed'
    print(json.dumps({'report': str(target / 'service_validation.json'), 'status': report['status']}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--origin', required=True)
    run(parser.parse_args())
