"""Interleaved N5 normalized SQL concurrency controls with equal role budgets.

Actual PostgreSQL is started only for its own trials. These are warm/repeated
SQL controls on materialized dashboard facts, not a production store selection.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import random
import shutil
import subprocess
import sys
from uuid import uuid4

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import hydrate_evidence
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest,freeze_harness
from hadoop_image_build import BASE,EXPECTED_BASE

COMPOSE=['docker','compose','-f','benchmark/roles/compose.yaml',
    '-f','benchmark/roles/compose_serving.yaml','-f','benchmark/roles/compose_query.yaml',
    '--profile','workers','--profile','serving','--profile','queries']
SERVICE='serving-postgres'
SEED=20261208


def image_id(name):
    return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def details(name):
    return json.loads(subprocess.check_output(['docker','inspect',name],text=True))[0]


def schedule():
    jobs=[]
    for repetition in range(1,6):
        group=[{'backend':backend,'clients':clients,'repetition':repetition}
               for backend in ('duckdb','postgresql') for clients in (1,5,10)]
        random.Random(SEED+repetition).shuffle(group)
        jobs.extend(group)
    return jobs


def run(args):
    experiment=current(args.experiment).resolve()
    assert Path(args.origin).name==args.origin
    ancestors={process.pid for process in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        state=json.loads(marker.read_text())
        if not isinstance(state,dict) or not state.get('pid_creation'):continue
        try:
            process=psutil.Process(state['pid'])
            if process.pid not in ancestors and process.create_time()==state['pid_creation']:
                if 'benchmark/roles/gate_queue.py' in ' '.join(process.cmdline()).replace('\\','/'):
                    raise RuntimeError('Another measured queue remains live')
        except psutil.NoSuchProcess:pass
    assert not subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
    assert image_id(BASE)==EXPECTED_BASE
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    trial=experiment/'runs'/args.origin
    primary=load_checked(trial,source)
    hydrate_evidence(trial)
    name='P3-sql-concurrency-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    jobs=schedule()
    report={'trial_id':name,'status':'running','candidate':'sql-query-concurrency-lifecycle',
        'core_sha256':source,'harness_sha256':freeze_harness(target),'jobs':jobs,'completed':[],
        'origin_trial':args.origin,'dataset_sha256':primary['dataset_sha256'],
        'source_database_sha256':digest(trial/'canonical.duckdb'),
        'seed':SEED,'repetitions':5,'rounds':50,'writes':True,
        'scope':'Normalized canonical dashboard SQL controls, N5 at 1/5/10 clients with synthetic atomic background changes. Not complete Gold store writes, production dashboard, cold OS cache, P3/P5 winner or SLA.',
        'resources':{'duckdb':{'worker_cpus':2,'worker_memory_bytes':5*1024**3},
            'postgresql':{'worker_cpus':1,'worker_memory_bytes':4*1024**3,'server_cpus':1,'server_memory_bytes':1024**3}},
        'compose_sha256':{file:digest(ROOT/'benchmark/roles'/file) for file in ('compose.yaml','compose_serving.yaml','compose_query.yaml')}}
    atomic_json(target/'service_validation.json',report)
    measured_sources=('query_trial.py','query_pack.py','query_postgres.py','serving_snapshot.py','artifact_io.py')
    with (target/'lifecycle.log').open('w',encoding='utf-8') as log:
        try:
            for index,job in enumerate(jobs):
                assert shutil.disk_usage(experiment).free>=8*1024**3
                assert core_fingerprint()==source and image_id(BASE)==EXPECTED_BASE
                for file in measured_sources:
                    assert digest(ROOT/'benchmark/roles'/file)==report['harness_sha256'][file],'SQL trial source changed during series'
                for file,checksum in report['compose_sha256'].items():
                    assert digest(ROOT/'benchmark/roles'/file)==checksum,'SQL resource configuration changed during series'
                if job['backend']=='postgresql':
                    code=subprocess.run(COMPOSE+['up','-d','--wait','--wait-timeout','180',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
                    assert code==0,'PostgreSQL not ready'
                    server=details('news-role-benchmark-serving-postgres-1')
                    assert server['Config']['Labels']['com.docker.compose.project']=='news-role-benchmark'
                    assert server['Config']['Labels']['com.docker.compose.service']==SERVICE
                    assert server['State']['Running'] and server['Config']['Image']=='postgres:16.6-bookworm'
                    assert not server['HostConfig'].get('PortBindings')
                    assert server['HostConfig']['NanoCpus']==10**9 and server['HostConfig']['Memory']==1024**3
                    worker='postgres-query-worker'
                else:
                    # Own PG is stopped before a DuckDB trial; no competing
                    # database server consumes the role's budget in that trial.
                    code=subprocess.run(COMPOSE+['stop','--timeout','20',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
                    assert code==0
                    worker='worker'
                before=set((experiment/'query_checks').glob('*/query_validation.json'))
                container='news-role-benchmark-worker-sql-query-'+uuid4().hex[:8]
                command=COMPOSE+['run','-T','--rm','--no-deps','--name',container,worker,'python',
                    'benchmark/roles/query_trial.py','/project/data_artifacts/architecture_benchmark/'+experiment.name+'/runs/'+args.origin,
                    '--backend',job['backend'],'--clients',str(job['clients']),'--rounds','50','--writes',
                    '--repetition',str(job['repetition'])]
                report['current_job']=dict(job,index=index,container=container,command=command)
                atomic_json(target/'service_validation.json',report)
                code=subprocess.run(command,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
                assert code==0,'SQL query control failed; inspect lifecycle.log'
                found=set((experiment/'query_checks').glob('*/query_validation.json'))-before
                assert len(found)==1
                proof=found.pop();value=json.loads(proof.read_text())
                assert value['status']=='passed' and value['source_sha256']==source
                assert value['backend']==job['backend'] and value['clients']==job['clients'] and value['repetition']==job['repetition']
                assert value['source_database_sha256']==report['source_database_sha256']
                assert all(value['harness_sha256'][file]==report['harness_sha256'][file] for file in measured_sources)
                quota,period=value['worker_limits']['cpu.max'].split()
                expected_cpus=1 if job['backend']=='postgresql' else 2
                expected_memory=(4 if job['backend']=='postgresql' else 5)*1024**3
                assert int(quota)==expected_cpus*int(period)
                assert int(value['worker_limits']['memory.max'])==expected_memory
                assert value['writes'] and value['writes_during_reads']>0
                assert value['business_source_unchanged'] and value['production_pointer_unchanged'] and value['source_database_unchanged']
                assert all(metric['samples']==job['clients']*50 for metric in value['query_metrics'].values())
                if job['backend']=='postgresql':assert value['independent_duckdb_query_control']
                report['completed'].append(dict(job,report=str(proof),sha256=digest(proof)))
                atomic_json(target/'service_validation.json',report)
            report['status']='passed'
        except BaseException as error:
            report.update(status='failed',error=repr(error));raise
        finally:
            subprocess.run(COMPOSE+['logs','--no-color','--tail','100',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            stop=subprocess.run(COMPOSE+['stop','--timeout','20',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            report['cleanup_exit_code']=stop.returncode
            report['baseline_image_unchanged']=image_id(BASE)==EXPECTED_BASE
            report['business_source_unchanged']=core_fingerprint()==source
            report['production_pointer_unchanged']=digest(pointer)==pointer_sha
            if stop.returncode or not all(report[key] for key in ('baseline_image_unchanged','business_source_unchanged','production_pointer_unchanged')):report['status']='invalid'
            report['finished_at']=datetime.now(timezone.utc).isoformat()
            atomic_json(target/'service_validation.json',report)
    assert report['status']=='passed' and len(report['completed'])==30
    print(json.dumps({'report':str(target/'service_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--origin',required=True)
    run(parser.parse_args())
