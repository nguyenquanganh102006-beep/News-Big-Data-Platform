"""Queue initial capacity/processor trials after an observed baseline owner.

This does not select winners or mark P0/P1 complete. Engine coverage, pressure,
update/late-data, query, remaining storage/broker phases and canary remain.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import random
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
    assert core_fingerprint()==source
    owner=psutil.Process(args.controller_pid)
    assert 'benchmark/roles/p0_queue.py' in ' '.join(owner.cmdline()).replace('\\','/')
    created=owner.create_time()
    state_path=experiment/'post_baseline.json'
    assert not state_path.exists(),'Preserve prior queue evidence; resume must be explicitly audited'
    state={'phase':'waiting_observed_baseline_owner','pid':psutil.Process().pid,'source_sha256':source,
           'controller_pid':args.controller_pid,'controller_creation':created,'jobs':[]}
    atomic_json(state_path,state)
    deadline=time.monotonic()+10800
    while owner.is_running() and owner.create_time()==created:
        if time.monotonic()>deadline:
            raise TimeoutError('Baseline owner is still live; do not restart it')
        time.sleep(15)
    baseline=json.loads((experiment/'p0_queue.json').read_text())
    assert baseline['phase']=='baseline_series_complete_remaining_P0_and_P1_P8_pending'
    assert all(job.get('passed') for job in baseline['steps'].values())
    docker=['docker','compose','-f','benchmark/roles/compose.yaml','--profile','workers','run','--rm','--no-deps','worker','python']
    container='/project/data_artifacts/architecture_benchmark/'+experiment.name
    def call(name,command):
        assert core_fingerprint()==source
        active=subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
        assert not active, f'Another worker is live: {active}'
        log=experiment/f'post-{name}.log'
        assert not log.exists()
        record={'name':name,'status':'running','command':command,'log':str(log),'started_at':datetime.now(timezone.utc).isoformat()}
        state['jobs'].append(record);state['phase']=name;atomic_json(state_path,state)
        with log.open('w',encoding='utf-8') as output:
            process=subprocess.Popen(command,cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
            record['pid']=process.pid;record['pid_creation']=psutil.Process(process.pid).create_time()
            atomic_json(state_path,state)
            code=process.wait()
        record.update(exit_code=code,status='passed' if code==0 else 'failed',finished_at=datetime.now(timezone.utc).isoformat())
        atomic_json(state_path,state)
        assert code==0, f'Post-baseline job failed: {log}'
        assert core_fingerprint()==source
        return record
    call('structured-W0',docker+['benchmark/roles/processor_check.py','--experiment',container,'--processor','structured'])
    fixture=json.loads((experiment/'datasets/W3-238106-s20261201-frozen-v1/manifest.json').read_text())
    assert fixture['kind']=='W3' and fixture['ready']
    schedule=[{'dataset':fixture['id'],'processor':'polars','repetition':0,'purpose':'full-history capacity diagnostic'}]
    rng=random.Random(20261201)
    for dataset in ('W2-10000-s20261201-frozen-v1','W2-50000-s20261201-frozen-v1'):
        for repetition in range(1,6):
            processors=['polars','spark'];rng.shuffle(processors)
            schedule.extend({'dataset':dataset,'processor':processor,'repetition':repetition,'purpose':'initial processor main backfill'} for processor in processors)
    atomic_json(experiment/'initial_capacity_schedule.json',{'seed':20261201,'jobs':schedule,
                 'source_sha256':source,'selection_status':'not_evaluated','note':'Only initial Polars/Spark coverage; other P1 engines and P0 gates remain.'})
    for index,job in enumerate(schedule,1):
        before={path.parent.name for path in (experiment/'runs').glob('*/result.json')}
        record=call(f'bulk-{index:02d}-{job["processor"]}',docker+['benchmark/roles/bulk_trial.py','--experiment',container,
                    '--dataset',job['dataset'],'--processor',job['processor'],'--repetition',str(job['repetition'])])
        new=[path for path in (experiment/'runs').glob('*/result.json') if path.parent.name not in before]
        assert len(new)==1
        result=json.loads(new[0].read_text())
        assert result['status']=='passed' and result['production_pointer_unchanged'] and result['business_source_unchanged']
        record['evidence']={'result':str(new[0]),'sha256':digest(new[0])};atomic_json(state_path,state)
        hydrate_evidence(new[0].parent)
        validation=call(f'validate-{index:02d}',docker+['benchmark/roles/validate_worker.py',container+'/runs/'+new[0].parent.name])
        proof=new[0].parent/'worker_validation.json'
        assert json.loads(proof.read_text())['passed']
        validation['evidence']={'validation':str(proof),'sha256':digest(proof)};atomic_json(state_path,state)
    state['phase']='initial_capacity_series_complete_remaining_plan_pending';atomic_json(state_path,state)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--controller-pid',type=int,required=True)
    run(parser.parse_args())
