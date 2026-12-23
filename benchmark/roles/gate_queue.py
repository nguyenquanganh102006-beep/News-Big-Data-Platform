"""Sequential, explicitly resumable functional/measurement jobs from a frozen plan.

Never restarts a live worker. Completed archived outputs may be adopted after a
lost controller; failed attempts/logs remain. Passing a queue is not P0-P8 done.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from uuid import uuid4

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import hydrate_evidence
from experiment import current,core_fingerprint,digest


def output_ok(value,spec,source):
    if not (value.get('status')=='passed' or value.get('passed') is True):return False
    if any(value.get(key)!=expected for key,expected in spec.get('expected',{}).items()):return False
    if value.get('business_source_unchanged') is False or value.get('production_pointer_unchanged') is False:return False
    if value.get('core_sha256',source)!=source:return False
    return True


def newly_written(path,attempt):
    key=str(path)
    if key not in attempt['before']:return True
    before=attempt.get('before_sha256',{}).get(key)
    return before is not None and digest(path)!=before


def external_jar(experiment,reference,key,source):
    experiment=Path(experiment).resolve()
    match=re.fullmatch(r'ROLE_([A-Z]+)_JAR',key)
    if not match:raise ValueError('Invalid SDK JAR environment key')
    queue=(experiment/reference['queue']).resolve()
    if queue.parent!=experiment:raise ValueError('External queue escaped the experiment')
    state=json.loads(queue.read_text())
    if state.get('source_sha256')!=source or state.get('phase')!='gate_queue_complete_remaining_plan_pending':
        raise ValueError('External SDK queue is not complete for this business core')
    for step in state['steps'].values():
        if step['status']!='passed':raise ValueError('External SDK gate did not pass')
        proof=Path(step['evidence']['path']).resolve()
        if not (proof.is_relative_to(experiment) or proof.is_relative_to(experiment.parent/'tools')):
            raise ValueError('External SDK evidence escaped isolated artifacts')
        if digest(proof)!=step['evidence']['sha256']:raise ValueError('External SDK proof changed')
    selected=Path(state['steps'][reference['step']]['evidence']['path']).resolve()
    build=json.loads(selected.read_text())
    if build.get('status')!='passed' or build.get('engine')!=match.group(1).lower():
        raise ValueError('Wrong SDK build for requested engine')
    jar=Path(build['jar']).resolve()
    if not jar.is_relative_to(experiment.parent/'tools') or digest(jar)!=build['jar_sha256']:
        raise ValueError('External SDK binary changed or escaped tools')
    return jar


def run(args):
    experiment=current(args.experiment).resolve()
    plan_path=Path(args.plan).resolve()
    assert plan_path.parent==experiment
    plan=json.loads(plan_path.read_text())
    assert re.fullmatch(r'[A-Za-z0-9_-]+',plan['id'])
    marker=experiment/(plan['id']+'.json')
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    if plan.get('requires_queue'):
        dependency=(experiment/plan['requires_queue']).resolve()
        assert dependency.parent==experiment
        required=json.loads(dependency.read_text())
        assert required['source_sha256']==source and required['phase']=='gate_queue_complete_remaining_plan_pending'
        assert all(step['status']=='passed' for step in required['steps'].values())
        for step in required['steps'].values():
            assert digest(Path(step['evidence']['path']))==step['evidence']['sha256']
    if marker.exists():
        assert args.resume,'Use --resume only after auditing the previous owner'
        state=json.loads(marker.read_text())
        if psutil.pid_exists(state['pid']):
            owner=psutil.Process(state['pid'])
            assert owner.create_time()!=state['pid_creation'],'Previous queue owner is still live'
        assert state['source_sha256']==source and state['plan_sha256']==digest(plan_path)
        backup=experiment/(plan['id']+'-before-'+datetime.now(timezone.utc).strftime('%H%M%S%f')+'.json')
        atomic_json(backup,state)
        if getattr(args,'resume_paused_broker',False):
            from broker_pause import prepare
            prepare(experiment,plan,state,backup)
        state['prior_attempt']=str(backup)
    else:
        state={'source_sha256':source,'plan_sha256':digest(plan_path),'steps':{}}
    state.pop('error',None)  # The backup preserves the previous failed attempt.
    state.update(pid=psutil.Process().pid,pid_creation=psutil.Process().create_time(),phase='starting')
    atomic_json(marker,state)

    def no_worker():
        active=subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
        assert not active,'A worker is still live; observe it before resuming: '+active
        builds=subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-build-','--format','{{.Names}}'],text=True).strip()
        assert not builds,'An SDK build is still live; observe it before resuming: '+builds

    def parent(step):
        path=Path(state['steps'][step]['evidence']['path']).parent
        assert path.is_relative_to(experiment)
        return path

    def outputs(spec):
        if spec.get('fixed'):
            path=(experiment/spec['fixed']).resolve();assert path.is_relative_to(experiment)
            return [path] if path.exists() else []
        if spec.get('parent_step'):
            path=parent(spec['parent_step'])/spec['file']
            return [path] if path.exists() else []
        directory=experiment.parent/'tools' if spec['directory']=='@tools' else experiment/spec['directory']
        directory=directory.resolve()
        assert directory.is_relative_to(experiment) or directory==experiment.parent/'tools'
        return sorted(directory.glob('*/'+spec['file']))

    def token(value):
        if value=='@host_experiment':return str(experiment)
        if value=='@container_experiment':return '/project/data_artifacts/architecture_benchmark/'+experiment.name
        if value.startswith('@trial:'):
            return '/project/data_artifacts/architecture_benchmark/'+experiment.name+'/'+parent(value[7:]).relative_to(experiment).as_posix()
        return value

    def verify(path,spec):
        value=json.loads(path.read_text())
        assert output_ok(value,spec,source),'Output gate failed: '+str(path)
        if path.name=='result.json':
            assert (path.parent/'artifact_archive.json').exists(),'Passed output lacks a complete archive; audit before retrying'
        return value

    try:
        no_worker()
        for spec in plan['jobs']:
            name=spec['name'];assert re.fullmatch(r'[A-Za-z0-9_-]+',name)
            assert source==core_fingerprint() and digest(plan_path)==state['plan_sha256']
            job=state['steps'].setdefault(name,{'status':'pending','attempts':[]})
            if job['status']=='passed':
                path=Path(job['evidence']['path'])
                assert digest(path)==job['evidence']['sha256'];verify(path,spec['output']);continue
            no_worker()
            if job['status'] in ('running','failed'):
                last=job['attempts'][-1]
                if psutil.pid_exists(last['pid']):
                    prior=psutil.Process(last['pid'])
                    assert prior.create_time()!=last['pid_creation'],'Prior child process remains live; do not replace it'
                discovered=[path for path in outputs(spec['output']) if newly_written(path,last)]
                accepted=[path for path in discovered if output_ok(json.loads(path.read_text()),spec['output'],source)]
                if accepted:
                    assert len(accepted)==1,'Ambiguous retained outputs; do not guess'
                    verify(accepted[0],spec['output'])
                    job.update(status='passed',adopted_retained_output=True,evidence={'path':str(accepted[0]),'sha256':digest(accepted[0])})
                    atomic_json(marker,state);continue
                assert args.retry_failed,'No complete retained output; preserve failure and explicitly use --retry-failed after repair'
            if spec['kind']=='worker' and Path(spec['args'][0]).name in ('bulk_trial.py','live_trial.py','processor_backfill_trial.py','processor_live_trial.py','format_trial.py','layout_trial.py'):
                minimum=plan.get('minimum_host_free_bytes',8*1024**3)
                available=shutil.disk_usage(experiment).free
                assert available>=minimum, f'Insufficient physical host space before measurement: {available} < {minimum}; keep completed evidence and audit private benchmark copies before continuing'
            if spec.get('hydrate'):
                value=spec['hydrate']
                path=parent(value[8:]) if value.startswith('@parent:') else experiment/value
                hydrate_evidence(path)
            attempt=len(job['attempts'])+1
            log=experiment/(plan['id']+'-'+name+'-'+str(attempt)+'.log');assert not log.exists()
            if spec['kind']=='worker':
                container='news-role-benchmark-worker-q-'+name+'-'+uuid4().hex[:8]
                service=spec.get('worker_service','worker')
                if service not in ('worker','layout-worker','accelerated-worker'):
                    raise ValueError('Unknown benchmark worker')
                compose='compose_hadoop.yaml' if service=='layout-worker' else 'compose.yaml'
                if service=='accelerated-worker':
                    if spec['args'][0] not in ('benchmark/roles/replay_serving.py','benchmark/roles/cuda_check.py'):
                        raise ValueError('Unexpected accelerated workload')
                    compose='compose_accelerated.yaml'
                command=['docker','compose','-f','benchmark/roles/'+compose,'--profile','workers','run','-T','--rm','--no-deps','--name',container]
                for key,reference in spec.get('jar_from_queue',{}).items():
                    jar=external_jar(experiment,reference,key,source)
                    command+=['-e',key+'=/project/data_artifacts/architecture_benchmark/'+jar.relative_to(experiment.parent).as_posix()]
                for key,build_step in spec.get('jar_environment',{}).items():
                    build=json.loads(Path(state['steps'][build_step]['evidence']['path']).read_text())
                    jar=Path(build['jar']).resolve()
                    assert jar.is_relative_to(experiment.parent/'tools') and digest(jar)==build['jar_sha256']
                    command+=['-e',key+'=/project/data_artifacts/architecture_benchmark/'+jar.relative_to(experiment.parent).as_posix()]
                for key,value in spec.get('jar_paths',{}).items():
                    assert re.fullmatch(r'ROLE_[A-Z]+_JAR',key)
                    jar=Path(value).resolve()
                    assert jar.is_relative_to(experiment.parent/'tools')
                    build=json.loads((jar.parent/'build.json').read_text())
                    assert build['status']=='passed' and digest(jar)==build['jar_sha256']
                    command+=['-e',key+'=/project/data_artifacts/architecture_benchmark/'+jar.relative_to(experiment.parent).as_posix()]
                command+=[service,'python']+[token(value) for value in spec['args']]
            else:
                assert spec['kind']=='host'
                command=[sys.executable]+[token(value) for value in spec['args']]
            record={'command':command,'before':[str(path) for path in outputs(spec['output'])],
                    'before_sha256':{str(path):digest(path) for path in outputs(spec['output'])},
                    'log':str(log),'started_at':datetime.now(timezone.utc).isoformat()}
            job['attempts'].append(record);job['status']='running';state['phase']=name
            with log.open('w',encoding='utf-8') as output:
                process=subprocess.Popen(command,cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
                record.update(pid=process.pid,pid_creation=psutil.Process(process.pid).create_time())
                atomic_json(marker,state);code=process.wait()
            record.update(exit_code=code,finished_at=datetime.now(timezone.utc).isoformat())
            if code:
                job['status']='failed';atomic_json(marker,state)
                raise RuntimeError('Job failed; inspect '+str(log))
            paths=[path for path in outputs(spec['output']) if str(path) not in record['before'] or spec['output'].get('fixed') or spec['output'].get('parent_step')]
            assert len(paths)==1,'Expected exactly one completed output'
            verify(paths[0],spec['output'])
            job.update(status='passed',evidence={'path':str(paths[0]),'sha256':digest(paths[0])})
            atomic_json(marker,state)
        state['phase']='gate_queue_complete_remaining_plan_pending';atomic_json(marker,state)
    except BaseException as error:
        state['error']=repr(error);atomic_json(marker,state);raise


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--plan',required=True)
    parser.add_argument('--resume',action='store_true');parser.add_argument('--retry-failed',action='store_true')
    parser.add_argument('--resume-paused-broker',action='store_true',help='Recreate a stopped broker after an explicit user pause with no exported result')
    run(parser.parse_args())
