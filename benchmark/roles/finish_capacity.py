"""Finish the frozen schedule after losing the controller at bulk-20.

Adopt the complete retained worker archive, validate it, then run bulk-21.
Original controller and incomplete stdout remain unchanged as incident evidence.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import subprocess
import sys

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
    previous_path=experiment/'resumed_capacity.json'
    previous=json.loads(previous_path.read_text())
    assert previous['source_sha256']==source and previous['phase']=='bulk-20-spark'
    assert previous['jobs'][-1]['name']=='bulk-20-spark' and previous['jobs'][-1]['status']=='running'
    assert all(row['status']=='passed' for row in previous['jobs'][:-1])
    if psutil.pid_exists(previous['pid']):
        command=' '.join(psutil.Process(previous['pid']).cmdline()).replace('\\','/')
        assert 'benchmark/roles/resume_capacity.py' not in command,'Prior controller is still live'
    schedule_path=experiment/'initial_capacity_schedule.json'
    schedule=json.loads(schedule_path.read_text())
    assert len(schedule['jobs'])==21 and schedule['jobs'][-2]['processor']=='spark' and schedule['jobs'][-1]['processor']=='polars'
    assert digest(schedule_path)==previous['schedule_sha256']
    marker=experiment/'capacity_finish.json'
    assert not marker.exists(),'Preserve prior finish evidence; another resume needs an audit'
    state={'phase':'preflight','pid':psutil.Process().pid,'pid_creation':psutil.Process().create_time(),
           'source_sha256':source,'prior_controller_sha256':digest(previous_path),
           'schedule_sha256':digest(schedule_path),'jobs':[],
           'incident':'Controller/CLI disappeared; retained bulk-20 worker completed independently. Cause not inferred.'}
    atomic_json(marker,state)
    docker=['docker','compose','-f','benchmark/roles/compose.yaml','--profile','workers','run','-T','--rm','--no-deps','worker','python']
    container='/project/data_artifacts/architecture_benchmark/'+experiment.name

    def call(name,command):
        assert source==core_fingerprint() and digest(previous_path)==state['prior_controller_sha256']
        active=subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
        assert not active,'Another worker is live: '+active
        log=experiment/('finish-'+name+'.log');assert not log.exists()
        row={'name':name,'command':command,'status':'running','started_at':datetime.now(timezone.utc).isoformat(),'log':str(log)}
        state['jobs'].append(row);state['phase']=name
        with log.open('w',encoding='utf-8') as output:
            process=subprocess.Popen(command,cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
            row.update(pid=process.pid,pid_creation=psutil.Process(process.pid).create_time())
            atomic_json(marker,state);code=process.wait()
        row.update(status='passed' if code==0 else 'failed',exit_code=code,finished_at=datetime.now(timezone.utc).isoformat())
        atomic_json(marker,state)
        assert code==0,'Finish job failed: '+str(log)
        assert source==core_fingerprint()
        return row

    try:
        missing=schedule['jobs'][-2]
        candidates=[]
        for path in (experiment/'runs').glob('*/result.json'):
            result=json.loads(path.read_text())
            if result.get('profile')=='actual-Runtime-closed-watermark' and result.get('candidate')==missing['processor'] and result.get('workload')==missing['dataset'] and result.get('repetition')==missing['repetition']:
                candidates.append(path)
        assert len(candidates)==1,'Do not guess which interrupted result to adopt'
        result_path=candidates[0];result=json.loads(result_path.read_text())
        assert result['status']=='passed' and result['core_sha256']==source
        assert result['production_pointer_unchanged'] and result['business_source_unchanged'] and result['replay_unchanged']
        assert result['auxiliary_manifest_sha256']==digest(experiment/'auxiliary_manifest.json')
        manifest=json.loads((experiment/'datasets'/missing['dataset']/'manifest.json').read_text())
        assert result['kafka_committed']==result['input_rows']==manifest['rows']
        assert result['dataset_sha256']==manifest['raw_sha256']
        # Verify the broker also retained the acknowledged watermark after recovery.
        from kafka import KafkaConsumer,TopicPartition
        consumer=KafkaConsumer(bootstrap_servers='127.0.0.1:39092',group_id=result['trial_id'].lower()+'-consumer',enable_auto_commit=False)
        try:
            tp=TopicPartition('role-'+result['trial_id'].lower(),0)
            assert consumer.committed(tp)==consumer.end_offsets([tp])[tp]==result['input_rows']
        finally:consumer.close()
        hydrate_evidence(result_path.parent)
        state['jobs'].append({'name':'bulk-20-retained-archive','status':'passed','prior_cli_exit_code':None,
                              'basis':'Complete immutable archive, passed internal result, retained broker watermark; post-validation follows',
                              'evidence':{'result':str(result_path),'sha256':digest(result_path)}})
        checked=call('validate-20',docker+['benchmark/roles/validate_worker.py',container+'/runs/'+result_path.parent.name])
        proof=result_path.parent/'worker_validation.json';assert json.loads(proof.read_text())['passed']
        checked['evidence']={'validation':str(proof),'sha256':digest(proof)};atomic_json(marker,state)
        final=schedule['jobs'][-1]
        before={path.parent.name for path in (experiment/'runs').glob('*/result.json')}
        row=call('bulk-21-polars',docker+['benchmark/roles/bulk_trial.py','--experiment',container,'--dataset',final['dataset'],
                                        '--processor',final['processor'],'--repetition',str(final['repetition'])])
        new=[path for path in (experiment/'runs').glob('*/result.json') if path.parent.name not in before]
        assert len(new)==1
        final_result=json.loads(new[0].read_text())
        assert final_result['status']=='passed' and final_result['core_sha256']==source
        assert final_result['candidate']==final['processor'] and final_result['workload']==final['dataset'] and final_result['repetition']==final['repetition']
        row['evidence']={'result':str(new[0]),'sha256':digest(new[0])};atomic_json(marker,state)
        hydrate_evidence(new[0].parent)
        checked=call('validate-21',docker+['benchmark/roles/validate_worker.py',container+'/runs/'+new[0].parent.name])
        proof=new[0].parent/'worker_validation.json';assert json.loads(proof.read_text())['passed']
        checked['evidence']={'validation':str(proof),'sha256':digest(proof)}
        state['phase']='initial_capacity_series_complete_remaining_plan_pending';atomic_json(marker,state)
    except BaseException as error:
        state.update(phase='failed',error=repr(error));atomic_json(marker,state);raise


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
