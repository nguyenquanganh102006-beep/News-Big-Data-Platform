"""Queue correctness gates and warm trials AFTER an observed cold controller.

No concurrent candidate loads. A failed/missing cold suite stops this queue;
the runner never restarts an existing cold trial from a stale state file.
"""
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
from experiment import current
from a2.config import atomic_json


def run(args):
    experiment = current(args.experiment)
    controller = psutil.Process(args.controller_pid)
    if 'benchmark/roles/suite.py' not in ' '.join(controller.cmdline()).replace('\\', '/'):
        raise ValueError('Expected the actual cold-suite process, not an arbitrary PID')
    creation = controller.create_time()
    lock = experiment/'continuation.lock'
    descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    os.write(descriptor, json.dumps({'pid': os.getpid(), 'created': psutil.Process().create_time()}).encode())
    os.close(descriptor)
    state_path = experiment/'continuation.json'
    state = {'phase': 'waiting_cold_controller', 'pid': os.getpid(),
             'controller_pid': args.controller_pid, 'controller_creation': creation, 'steps': {}}
    atomic_json(state_path, state)
    try:
        deadline = time.monotonic()+10800
        while controller.is_running() and controller.create_time() == creation:
            if time.monotonic() > deadline:
                raise TimeoutError('Observed controller still running after three hours; inspect it')
            time.sleep(15)
        suite = json.loads((experiment/'suite-W1-cold.json').read_text(encoding='utf-8'))
        if suite['phase'] != 'repetitions_complete' or not all(job.get('accepted') for job in suite['jobs'].values()):
            raise RuntimeError('Cold suite did not complete successfully; do not start queued loads')
        docker = ['docker', 'compose', '-f', 'benchmark/roles/compose.yaml', '--profile', 'workers',
                  'run', '--rm', '--no-deps', 'worker', 'python']
        container_experiment = '/project/data_artifacts/architecture_benchmark/'+experiment.name
        steps = []
        for number, job in sorted(suite['jobs'].items(), key=lambda item: int(item[0])):
            steps.append(('gold-cold-'+number, docker+['benchmark/roles/gold_reference.py',
                          container_experiment+'/runs/'+job['trial']]))
        steps.append(('spark-functional-W0', docker+['benchmark/roles/processor_check.py',
                      '--experiment', container_experiment, '--processor', 'spark']))
        steps.append(('baseline-warm-5', [sys.executable, '-u', 'benchmark/roles/suite.py',
                      '--experiment', str(experiment), '--repetitions', '5', '--cache-profile', 'warm']))
        for name, command in steps:
            state['phase'] = name
            log = experiment/(name+'-queued.log')
            if log.exists():
                raise FileExistsError(f'Preserve previous queued evidence: {log}')
            state['steps'][name] = {'status': 'running', 'log': str(log),
                                    'started_at': datetime.now(timezone.utc).isoformat()}
            atomic_json(state_path, state)
            with log.open('w', encoding='utf-8') as output:
                process = subprocess.Popen(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
                state['steps'][name]['pid'] = process.pid
                atomic_json(state_path, state)
                code = process.wait()
            state['steps'][name].update(status='passed' if code == 0 else 'failed', exit_code=code)
            atomic_json(state_path, state)
            if code:
                raise RuntimeError(f'Queued gate failed: {name}; inspect {log}')
        state['phase'] = 'queued_steps_complete'
        atomic_json(state_path, state)
    except BaseException as error:
        state.update(phase='stopped_on_error', error=repr(error))
        atomic_json(state_path, state)
        raise
    finally:
        lock.unlink()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--controller-pid', type=int, required=True)
    run(parser.parse_args())
