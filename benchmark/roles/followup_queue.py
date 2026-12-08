"""Run the next functional gates only after an observed capacity owner exits.

This is a partial execution queue, not a completion or architecture selection.
No competing measured jobs, no silent resume, no replacement of failed evidence.
"""
import argparse
from datetime import datetime, timezone
import json
import shutil
from pathlib import Path
import subprocess
import sys
import time

import psutil

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import hydrate_evidence
from experiment import current, core_fingerprint, digest


def run(args):
    experiment = current(args.experiment).resolve()
    source = json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert source == core_fingerprint()
    owner = psutil.Process(args.observed_owner)
    owner_command=' '.join(owner.cmdline()).replace('\\','/')
    assert any(name in owner_command for name in ('benchmark/roles/post_baseline.py','benchmark/roles/resume_capacity.py','benchmark/roles/finish_capacity.py'))
    owner_state=('capacity_finish.json' if 'finish_capacity.py' in owner_command else
                 'resumed_capacity.json' if 'resume_capacity.py' in owner_command else 'post_baseline.json')
    creation = owner.create_time()
    marker = experiment/'followup_queue.json'
    previous_wait=None
    if marker.exists():
        assert args.resume_wait, 'Preserve old queue; resumption requires an explicit audit'
        prior=json.loads(marker.read_text())
        assert prior['jobs']==[], 'Only an unstarted waiting queue can use --resume-wait'
        if psutil.pid_exists(prior['pid']):
            old_owner=psutil.Process(prior['pid'])
            assert old_owner.create_time()!=prior['pid_creation'], 'Previous waiting owner is still live'
        previous_wait=experiment/('followup-wait-'+datetime.now(timezone.utc).strftime('%H%M%S%f')+'.json')
        shutil.copy2(marker,previous_wait)
    state = {'phase': 'waiting_observed_capacity_owner', 'pid': psutil.Process().pid,
             'pid_creation': psutil.Process().create_time(), 'source_sha256': source,
             'observed_owner': owner.pid, 'observed_owner_creation': creation,'observed_controller_state':owner_state,
             'prior_wait_evidence':str(previous_wait) if previous_wait else None,'jobs': []}
    atomic_json(marker, state)
    deadline = time.monotonic()+48*3600
    while owner.is_running() and owner.create_time() == creation:
        if time.monotonic() > deadline:
            raise TimeoutError('Observed owner still live; do not replace it')
        time.sleep(15)
    previous = json.loads((experiment/owner_state).read_text())
    assert previous['phase'] == 'initial_capacity_series_complete_remaining_plan_pending'
    assert previous['jobs'] and all(job['status'] == 'passed' for job in previous['jobs'])
    docker = ['docker', 'compose', '-f', 'benchmark/roles/compose.yaml', '--profile', 'workers',
              'run', '--rm', '--no-deps', 'worker', 'python']
    container = '/project/data_artifacts/architecture_benchmark/'+experiment.name

    def call(name, command):
        assert source == core_fingerprint()
        active = subprocess.check_output(['docker', 'ps', '--filter', 'name=news-role-benchmark-worker',
                                          '--format', '{{.Names}}'], text=True).strip()
        assert not active, 'Another worker is live: '+active
        log = experiment/('followup-'+name+'.log')
        assert not log.exists()
        job = {'name': name, 'command': command, 'status': 'running',
               'started_at': datetime.now(timezone.utc).isoformat(), 'log': str(log)}
        state['jobs'].append(job)
        state['phase'] = name
        with log.open('w', encoding='utf-8') as output:
            process = subprocess.Popen(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
            job['pid'] = process.pid
            job['pid_creation'] = psutil.Process(process.pid).create_time()
            atomic_json(marker, state)
            code = process.wait()
        job.update(status='passed' if code == 0 else 'failed', exit_code=code,
                   finished_at=datetime.now(timezone.utc).isoformat())
        atomic_json(marker, state)
        assert code == 0, 'Gate failed; preserve log '+str(log)
        assert source == core_fingerprint()

    call('W5-updates', docker+['benchmark/roles/update_trial.py', '--experiment', container])
    # Query-core checks are functional only. Full native publication concurrency
    # and cold-cache/profile repetitions remain separate required experiments.
    fixture = container+'/runs/P1-bulk-polars-170829-29903e'
    for clients in (1, 5, 10):
        for writes in (False, True):
            call(f'W6-{clients}-'+('writes' if writes else 'reads'),
                 docker+['benchmark/roles/query_trial.py', fixture, '--clients', str(clients)]
                 +(['--writes'] if writes else []))
    before = {path.parent.name for path in (experiment/'runs').glob('*/result.json')}
    call('structured-W0-full', docker+['benchmark/roles/bulk_trial.py', '--experiment', container,
                                      '--dataset', 'W0-500-s20261201-dated-v1', '--processor', 'structured'])
    new = [path for path in (experiment/'runs').glob('*/result.json') if path.parent.name not in before]
    assert len(new) == 1
    hydrate_evidence(new[0].parent)
    call('structured-W0-validation', docker+['benchmark/roles/validate_worker.py',
                                             container+'/runs/'+new[0].parent.name])
    call('flink-build', [sys.executable, 'benchmark/roles/build_java.py', '--experiment', str(experiment)])
    builds = sorted(experiment.parent.glob('tools/*/build.json'), key=lambda path: path.stat().st_mtime_ns)
    assert builds
    proof = json.loads(builds[-1].read_text())
    jar = builds[-1].parent/'flink-row-processor.jar'
    assert proof['status'] == 'passed' and digest(jar) == proof['jar_sha256']
    # Compose environment options must precede the service identifier.
    gate = docker[:-2]+['-e', 'ROLE_FLINK_JAR=/project/data_artifacts/architecture_benchmark/'
                        +jar.relative_to(experiment.parent).as_posix(), 'worker', 'python']
    call('flink-W0-silver', gate+['benchmark/roles/processor_check.py', '--experiment', container,
                                 '--processor', 'flink'])
    state['phase'] = 'functional_followup_complete_remaining_plan_pending'
    atomic_json(marker, state)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--observed-owner', type=int, required=True)
    parser.add_argument('--resume-wait',action='store_true')
    run(parser.parse_args())
