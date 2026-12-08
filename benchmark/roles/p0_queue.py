"""Sequential P0 follow-up with evidence-checked resume and no winner claim."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import psutil

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current, digest, core_fingerprint


def run(args):
    experiment = current(args.experiment).resolve()
    frozen = json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint() == frozen
    state_path = experiment/'p0_queue.json'
    state = json.loads(state_path.read_text()) if state_path.exists() else {'steps': {}, 'source_sha256': frozen}
    if state.get('pid') and psutil.pid_exists(state['pid']):
        owner = psutil.Process(state['pid'])
        if owner.create_time() == state.get('pid_creation'):
            raise RuntimeError('Previous queue owner is still live')
    for record in state['steps'].values():
        if not record.get('passed') and record.get('pid') and psutil.pid_exists(record['pid']):
            process = psutil.Process(record['pid'])
            if record.get('pid_creation') is None:
                raise RuntimeError('Legacy child PID still exists; inspect its identity before resuming')
            if process.create_time() == record.get('pid_creation'):
                raise RuntimeError('An unfinished child controller is still live; inspect it before resuming')
    assert state['source_sha256'] == frozen
    state.update(pid=os.getpid(), pid_creation=psutil.Process().create_time(), phase='waiting_fault_export')
    atomic_json(state_path, state)
    container_experiment = '/project/data_artifacts/architecture_benchmark/'+experiment.name
    docker = ['docker', 'compose', '-f', 'benchmark/roles/compose.yaml', '--profile', 'workers',
              'run', '--rm', '--no-deps', 'worker', 'python']
    def workers():
        return subprocess.check_output(['docker', 'ps', '--filter', 'name=news-role-benchmark-worker',
                                        '--format', '{{.Names}}'], text=True).split()
    live = workers()
    if live:
        assert live == [args.wait_container], f'Unexpected active worker(s): {live}'
        inspected = json.loads(subprocess.check_output(['docker', 'inspect', args.wait_container], text=True))[0]
        command = ' '.join(inspected['Config']['Cmd'])
        assert 'fault_trial.py' in command and container_experiment in command
        deadline = time.monotonic()+10800
        while True:
            active = workers()
            if not active:
                break
            assert active == [args.wait_container], 'Another benchmark load started during wait'
            if time.monotonic() > deadline:
                raise TimeoutError('Observed fault worker is still live; inspect without restarting')
            time.sleep(15)
    fault_path = experiment/'fault_checks'/args.fault_id/'fault_validation.json'
    fault = json.loads(fault_path.read_text())
    assert fault['status'] == 'passed' and fault['core_sha256'] == frozen
    assert fault['production_pointer_unchanged'] and fault['business_source_unchanged']
    assert set(fault['cases']) == {'none', 'after_journal', 'after_silver', 'before_publish', 'after_publish'}
    assert all(case['passed'] for case in fault['cases'].values())
    state['fault_evidence'] = {'path': str(fault_path), 'sha256': digest(fault_path)}
    atomic_json(state_path, state)

    def step(name, command, evidence):
        assert core_fingerprint() == frozen
        previous = state['steps'].get(name, {})
        if previous.get('passed'):
            if previous.get('command') is not None:
                assert previous['command'] == command, 'Stage identity reused for a different command'
            assert previous.get('evidence'), 'No evidence for completed job'
            assert all(Path(path).exists() and digest(path) == sha for path, sha in previous['evidence'].items())
            return previous
        assert not workers(), 'Do not run a candidate while another worker is live'
        attempt = previous.get('attempt', 0)+1
        log = experiment/f'queue-{name}-a{attempt}.log'
        assert not log.exists(), 'Preserve earlier attempt logs'
        record = {'passed': False, 'attempt': attempt, 'log': str(log), 'command': command,
                  'started_at': datetime.now(timezone.utc).isoformat()}
        state['phase'] = name
        state['steps'][name] = record
        atomic_json(state_path, state)
        with log.open('w', encoding='utf-8') as output:
            process = subprocess.Popen(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
            record['pid'] = process.pid
            record['pid_creation'] = psutil.Process(process.pid).create_time()
            atomic_json(state_path, state)
            code = process.wait()
        record['exit_code'] = code
        atomic_json(state_path, state)
        assert code == 0, f'{name} failed: {log}'
        paths = evidence()
        assert paths and core_fingerprint() == frozen
        record.update(passed=True, evidence={str(path): digest(path) for path in paths},
                      finished_at=datetime.now(timezone.utc).isoformat())
        atomic_json(state_path, state)
        return record

    def newest_report(folder, pattern, name):
        paths = sorted((experiment/folder).glob(pattern), key=lambda path: path.stat().st_mtime)
        path = paths[-1]
        report = json.loads(path.read_text())
        assert report['status'] == 'passed' and report.get('business_source_unchanged', True)
        if name:
            assert report.get('processor') == name
        return [path]

    step('spark-silver-W0', docker+['benchmark/roles/processor_check.py', '--experiment', container_experiment,
                             '--processor', 'spark'],
         lambda: newest_report('processor_checks', 'P1-spark-*/processor_validation.json', 'spark'))
    for processor in ('polars', 'spark'):
        result = step(processor+'-bulk-W0', docker+['benchmark/roles/bulk_trial.py', '--experiment', container_experiment,
                    '--dataset', 'W0-500-s20261201-dated-v1', '--processor', processor],
                    lambda processor=processor: newest_report('runs', 'P1-bulk-'+processor+'-*/result.json', None))
        trial = Path(next(iter(result['evidence']))).parent
        def validation_evidence(trial=trial):
            paths = sorted((trial/'checks').glob('*/validation.json'), key=lambda path: path.stat().st_mtime)
            assert json.loads(paths[-1].read_text())['passed']
            return [paths[-1]]
        step(processor+'-bulk-W0-validate', [sys.executable, 'benchmark/roles/validate_one.py', str(trial)], validation_evidence)
    for kind, size in [('W2', 10000), ('W2', 50000), ('W3', 0), ('W4', 0)]:
        def fixture_evidence(kind=kind, size=size):
            manifests = [path for path in (experiment/'datasets').glob(kind+'-*/manifest.json')
                         if json.loads(path.read_text()).get('kind') == kind and
                         (not size or json.loads(path.read_text())['rows'] == size)]
            assert len(manifests) == 1 and json.loads(manifests[0].read_text())['ready']
            return manifests
        step(f'fixture-{kind}-{size}', [sys.executable, 'benchmark/roles/workloads.py', '--experiment', str(experiment),
                                       '--kind', kind, '--size', str(size)], fixture_evidence)
    for profile in ('cold', 'warm'):
        suite_path = experiment/f'suite-W1-{profile}.json'
        def suite_evidence(path=suite_path):
            suite = json.loads(path.read_text())
            assert suite['phase'] == 'repetitions_complete' and len(suite['jobs']) == 5
            assert all(job.get('accepted') for job in suite['jobs'].values())
            return [path]
        step('baseline-'+profile, [sys.executable, '-u', 'benchmark/roles/suite.py', '--experiment', str(experiment),
                                   '--repetitions', '5', '--cache-profile', profile], suite_evidence)
        suite = json.loads(suite_path.read_text())
        for number, job in suite['jobs'].items():
            report = experiment/'runs'/job['trial']/'gold_reference_validation.json'
            def gold_evidence(path=report):
                assert json.loads(path.read_text())['passed']
                return [path]
            step(f'gold-{profile}-{number}', docker+['benchmark/roles/gold_reference.py',
                  container_experiment+'/runs/'+job['trial']], gold_evidence)
    step('summary', [sys.executable, 'benchmark/roles/baseline_summary.py', '--experiment', str(experiment)],
         lambda: [max((experiment/'summaries').glob('*/baseline_summary.json'), key=lambda path: path.stat().st_mtime)])
    state['phase'] = 'baseline_series_complete_remaining_P0_and_P1_P8_pending'
    atomic_json(state_path, state)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--wait-container', required=True)
    parser.add_argument('--fault-id', required=True)
    run(parser.parse_args())
