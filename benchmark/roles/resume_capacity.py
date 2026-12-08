"""Resume the frozen capacity schedule after an audited W3 verifier repair.

Original failed controller/evidence remain immutable. Observe a real repair
owner, adopt only its terminal four-gate proof, then run the remaining schedule.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import subprocess
import sys
import time

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import hydrate_evidence
from experiment import current,core_fingerprint,digest


def run(args):
    experiment=current(args.experiment).resolve()
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert source==core_fingerprint()
    old=experiment/'post_baseline.json'
    previous=json.loads(old.read_text())
    assert previous['jobs'][-1]['name']=='validate-01' and previous['jobs'][-1]['status']=='failed'
    if psutil.pid_exists(previous['pid']):
        command=' '.join(psutil.Process(previous['pid']).cmdline()).replace('\\','/')
        assert 'benchmark/roles/post_baseline.py' not in command,'Original controller remains live'
    marker=experiment/'resumed_capacity.json'
    assert not marker.exists(),'Preserve previous resume evidence; audit before another resume'
    repair_path=experiment/'repair_order_job.json'
    repair=json.loads(repair_path.read_text())
    assert repair['status']=='running','This controller must observe the actual repair process'
    owner=psutil.Process(repair['owner_pid']);birth=owner.create_time()
    child=psutil.Process(repair['pid'])
    assert child.create_time()==repair['pid_creation'] and child.ppid()==owner.pid
    assert 'validate_worker.py' in ' '.join(child.cmdline())
    state={'phase':'waiting_observed_repair_owner','pid':psutil.Process().pid,
           'pid_creation':psutil.Process().create_time(),'source_sha256':source,'jobs':[],
           'original_controller_sha256':digest(old),'repair_owner':owner.pid,'repair_owner_creation':birth}
    atomic_json(marker,state)
    try:
        deadline=time.monotonic()+48*3600
        while owner.is_running() and owner.create_time()==birth:
            if time.monotonic()>deadline:raise TimeoutError('Repair owner still live; do not replace it')
            time.sleep(15)
        repair=json.loads(repair_path.read_text())
        assert repair['status']=='passed' and repair['exit_code']==0
        assert repair['reference_driver_sha256']==digest(ROOT/'benchmark/roles/reference.py')
        original_bulk=next(row for row in previous['jobs'] if row['name']=='bulk-01-polars')
        trial=Path(original_bulk['evidence']['result']).parent
        assert trial.is_relative_to(experiment/'runs')
        assert digest(trial/'result.json')==original_bulk['evidence']['sha256']
        proof=trial/'worker_validation.json'
        validation=json.loads(proof.read_text())
        assert validation['passed'] and validation.get('scratch_release',{}).get('complete')
        assert {row['name'] for row in validation['checks']}=={'reference','serving','ui','gold'}
        for row in validation['checks']:
            path=(trial/row['report']).resolve()
            assert path.parent==trial and digest(path)==row['sha256'] and json.loads(path.read_text())['passed']
        state['jobs'].append({'name':'validate-01-order-repair','status':'passed','adopted_external_validation':True,
                              'command':repair['command'],'started_at':repair['started_at'],'finished_at':repair['finished_at'],
                              'repair_job_sha256':digest(repair_path),'evidence':{'validation':str(proof),'sha256':digest(proof)}})
        schedule_path=experiment/'initial_capacity_schedule.json'
        schedule=json.loads(schedule_path.read_text())
        assert schedule['source_sha256']==source and len(schedule['jobs'])==21
        assert schedule['jobs'][0]['dataset']=='W3-238106-s20261201-frozen-v1'
        state['schedule_sha256']=digest(schedule_path)
        docker=['docker','compose','-f','benchmark/roles/compose.yaml','--profile','workers','run','-T','--rm','--no-deps','worker','python']
        container='/project/data_artifacts/architecture_benchmark/'+experiment.name

        def call(name,command):
            assert core_fingerprint()==source and digest(old)==state['original_controller_sha256']
            assert digest(schedule_path)==state['schedule_sha256']
            active=subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
            assert not active,'Another worker is live: '+active
            log=experiment/('resume-'+name+'.log');assert not log.exists()
            row={'name':name,'command':command,'status':'running','started_at':datetime.now(timezone.utc).isoformat(),'log':str(log)}
            state['jobs'].append(row);state['phase']=name
            with log.open('w',encoding='utf-8') as output:
                process=subprocess.Popen(command,cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
                row.update(pid=process.pid,pid_creation=psutil.Process(process.pid).create_time())
                atomic_json(marker,state)
                code=process.wait()
            row.update(status='passed' if code==0 else 'failed',exit_code=code,finished_at=datetime.now(timezone.utc).isoformat())
            atomic_json(marker,state)
            assert code==0,'Capacity job failed: '+str(log)
            assert core_fingerprint()==source
            return row

        for index,job in enumerate(schedule['jobs'][1:],2):
            before={path.parent.name for path in (experiment/'runs').glob('*/result.json')}
            row=call(f'bulk-{index:02d}-{job["processor"]}',docker+['benchmark/roles/bulk_trial.py','--experiment',container,
                           '--dataset',job['dataset'],'--processor',job['processor'],'--repetition',str(job['repetition'])])
            new=[path for path in (experiment/'runs').glob('*/result.json') if path.parent.name not in before]
            assert len(new)==1
            result=json.loads(new[0].read_text())
            assert result['status']=='passed' and result['business_source_unchanged'] and result['production_pointer_unchanged']
            assert result['workload']==job['dataset'] and result['candidate']==job['processor'] and result['repetition']==job['repetition']
            row['evidence']={'result':str(new[0]),'sha256':digest(new[0])};atomic_json(marker,state)
            hydrate_evidence(new[0].parent)
            checked=call(f'validate-{index:02d}',docker+['benchmark/roles/validate_worker.py',container+'/runs/'+new[0].parent.name])
            proof=new[0].parent/'worker_validation.json'
            assert json.loads(proof.read_text())['passed']
            checked['evidence']={'validation':str(proof),'sha256':digest(proof)};atomic_json(marker,state)
        state['phase']='initial_capacity_series_complete_remaining_plan_pending'
        atomic_json(marker,state)
    except BaseException as error:
        state.update(phase='failed',error=repr(error));atomic_json(marker,state);raise


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
