"""Wait for a specific live queue owner, then run a dependent frozen queue.

An owner exit alone never authorizes progression: dependency completion and all
output hashes are checked by gate_queue. No process/container is restarted here.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import re
import subprocess
import sys
import time

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,digest


def same_owner(state,script='gate_queue.py'):
    try:
        process=psutil.Process(state['pid'])
        if process.create_time()!=state['pid_creation']:return False
        command=' '.join(process.cmdline()).replace('\\','/')
        if 'benchmark/roles/'+script not in command:
            raise RuntimeError('Dependency PID does not identify the expected controller')
        return True
    except psutil.NoSuchProcess:return False


def child_owner(process,marker,launcher_creation):
    """Resolve Windows venv launcher -> actual Python owner without restarting."""
    while True:
        if marker.exists():
            state=json.loads(marker.read_text())
            try:
                owner=psutil.Process(state['pid'])
                if owner.create_time()==state['pid_creation']:
                    assert owner.create_time()>=launcher_creation,'Child marker predates this launch'
                    assert owner.pid==process.pid or process.pid in {parent.pid for parent in owner.parents()},'Child marker belongs to an unrelated process'
                    assert 'benchmark/roles/gate_queue.py' in ' '.join(owner.cmdline()).replace('\\','/')
                    return owner.pid,owner.create_time()
            except psutil.NoSuchProcess:pass
        if process.poll() is not None:return None
        time.sleep(.25)  # A slow startup is observed, never treated as an exit.


def run(args):
    experiment=current(args.experiment).resolve()
    plan=Path(args.plan).resolve()
    assert plan.parent==experiment
    frozen=digest(plan);spec=json.loads(plan.read_text())
    assert re.fullmatch(r'[A-Za-z0-9_-]+',spec['id'])
    dependency=(experiment/spec['requires_queue']).resolve()
    assert dependency.parent==experiment
    owner_state=(experiment/args.owner_state).resolve() if args.owner_state else dependency
    assert owner_state.parent==experiment
    observed=json.loads(owner_state.read_text())
    owner_script='after_queue.py' if args.owner_state else 'gate_queue.py'
    attempt=getattr(args,'attempt',None)
    if attempt is not None:
        if not re.fullmatch(r'[a-zA-Z0-9_-]{1,32}',attempt):
            raise ValueError('Unexpected deferred attempt label')
        previous=json.loads((experiment/(spec['id']+'_deferred.json')).read_bytes())
        if (previous['phase']!='deferred_failed' or previous['plan_sha256']!=frozen
                or same_owner(previous,'after_queue.py') or (experiment/(spec['id']+'.json')).exists()):
            raise ValueError('Only an unstarted, unchanged dependent plan may be re-armed')
        for marker in experiment.glob('*_'+spec['id']+'_deferred.json'):
            if same_owner(json.loads(marker.read_bytes()),'after_queue.py'):
                raise RuntimeError('A deferred continuation is already watching this plan')
    stem=(attempt+'_' if attempt else '')+spec['id']
    report_path=experiment/(stem+'_deferred.json')
    assert not report_path.exists(),'Deferred attempt already exists; inspect it before creating another'
    report={'phase':'waiting_for_observed_owner','pid':psutil.Process().pid,
            'pid_creation':psutil.Process().create_time(),'plan':str(plan),'plan_sha256':frozen,
            'dependency':str(dependency),'observed_owner':observed['pid'],
            'owner_state':str(owner_state),'owner_script':owner_script,
            'observed_owner_creation':observed['pid_creation'],
            'started_at':datetime.now(timezone.utc).isoformat()}
    atomic_json(report_path,report)
    try:
        while same_owner(observed,owner_script):time.sleep(2)
        finished=json.loads(dependency.read_text())
        last_owner=json.loads(owner_state.read_text())
        assert last_owner['pid']==observed['pid'] and last_owner['pid_creation']==observed['pid_creation'], 'Dependency owner was replaced; audit before proceeding'
        if args.owner_state:assert last_owner['phase']=='dependent_queue_complete','Parent deferred queue did not complete'
        assert finished['phase']=='gate_queue_complete_remaining_plan_pending','Dependency did not finish successfully'
        assert digest(plan)==frozen,'Deferred plan changed'
        report['phase']='running_dependent_queue';report['dependency_sha256']=digest(dependency)
        atomic_json(report_path,report)
        command=[sys.executable,str(Path(__file__).with_name('gate_queue.py')),
                 '--experiment',str(experiment),'--plan',str(plan)]
        process=subprocess.Popen(command,cwd=ROOT)
        launcher_creation=psutil.Process(process.pid).create_time()
        report.update(child_launcher_pid=process.pid,child_launcher_creation=launcher_creation)
        atomic_json(report_path,report)
        resolved=child_owner(process,experiment/(spec['id']+'.json'),launcher_creation)
        observer=observer_output=None
        if resolved:
            report.update(child_pid=resolved[0],child_creation=resolved[1])
            observer_log=experiment/(stem+'_deferred_observer.log')
            observer_output=observer_log.open('x',encoding='utf-8')
            observer=subprocess.Popen([sys.executable,str(Path(__file__).with_name('host_resources.py')),
                '--experiment',str(experiment),'--observed-owner',str(resolved[0]),
                '--queue-state',spec['id']+'.json'],cwd=ROOT,stdout=observer_output,stderr=subprocess.STDOUT)
            report.update(observer_launcher_pid=observer.pid,observer_log=str(observer_log))
        else:report['observer_note']='Child exited before a live owner could be observed; no resource coverage claimed'
        atomic_json(report_path,report)
        code=process.wait()
        if observer:
            try:report['observer_exit_code']=observer.wait(timeout=30)
            except subprocess.TimeoutExpired:report['observer_note']='Observer still live at queue completion; inspect its handle/log, do not infer complete coverage'
            finally:observer_output.close()
        report.update(exit_code=code,phase='dependent_queue_complete' if code==0 else 'dependent_queue_failed')
        if code:raise RuntimeError('Dependent queue failed; inspect its per-attempt logs')
        assert json.loads((experiment/(spec['id']+'.json')).read_text())['phase']=='gate_queue_complete_remaining_plan_pending'
    except BaseException as error:
        report.update(phase='deferred_failed',error=repr(error));raise
    finally:
        report['finished_at']=datetime.now(timezone.utc).isoformat()
        atomic_json(report_path,report)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--plan',required=True)
    parser.add_argument('--owner-state',help='Optional already-live after_queue marker for a transitive dependency not yet created')
    parser.add_argument('--attempt',help='Preserve a failed deferred record and write a separately named continuation')
    run(parser.parse_args())
