"""Own MongoDB one-node replica-set lifecycle for functional P3 controls."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time
from uuid import uuid4

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,core_fingerprint,digest,freeze_harness
from hadoop_image_build import BASE,EXPECTED_BASE
from mongo_image_build import IMAGE

COMPOSE=['docker','compose','-f','benchmark/roles/compose.yaml','-f','benchmark/roles/compose_mongodb.yaml',
    '--profile','workers','--profile','mongo']
SERVICE='serving-mongodb'
CONTAINER='news-role-benchmark-serving-mongodb-1'


def image_id(name):
    return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def run(args):
    experiment=current(args.experiment).resolve();assert Path(args.origin).name==args.origin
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
    assert shutil.disk_usage(experiment).free>=8*1024**3 and image_id(BASE)==EXPECTED_BASE
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256'];assert core_fingerprint()==source
    queue=(experiment/args.build_queue).resolve();assert queue.parent==experiment
    state=json.loads(queue.read_text());assert state['source_sha256']==source
    selected=state['steps']['build_mongo_image'];assert selected['status']=='passed'
    proof=Path(selected['evidence']['path']).resolve();assert proof.is_relative_to(experiment.parent/'tools')
    assert digest(proof)==selected['evidence']['sha256']
    build=json.loads(proof.read_text())
    assert build['status']=='passed' and build['engine']=='mongo-image' and build['base_image_id']==EXPECTED_BASE
    assert build['image']==IMAGE and image_id(IMAGE)==build['image_id']
    assert digest(ROOT/'benchmark/roles/Dockerfile.mongo')==build['dockerfile_sha256']
    name='P3-mongodb-service-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'trial_id':name,'status':'running','candidate':'mongodb-fact-lifecycle','core_sha256':source,
        'harness_sha256':freeze_harness(target),'build_report':str(proof),'build_report_sha256':digest(proof),
        'worker_image_id':build['image_id'],'compose_sha256':digest(ROOT/'benchmark/roles/compose_mongodb.yaml'),
        'scope':'Own one-node MongoDB replica-set full tagged facts and native multi-document transaction functional gates. Not HA, power loss, complete live writer, N5 or store selection.'}
    atomic_json(target/'service_validation.json',report)
    with (target/'lifecycle.log').open('w',encoding='utf-8') as log:
        try:
            code=subprocess.run(COMPOSE+['up','-d','--wait','--wait-timeout','180',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert code==0,'Own MongoDB did not become ready'
            details=json.loads(subprocess.check_output(['docker','inspect',CONTAINER],text=True))[0]
            assert details['Config']['Labels']['com.docker.compose.project']=='news-role-benchmark'
            assert details['Config']['Labels']['com.docker.compose.service']==SERVICE
            assert details['State']['Running'] and details['Config']['Image']=='mongo:7.0.16'
            assert not details['HostConfig'].get('PortBindings')
            assert details['HostConfig']['NanoCpus']==10**9 and details['HostConfig']['Memory']==1536*1024**2
            report['service']={'id':details['Id'],'image_id':details['Image'],
                'memory_limit':details['HostConfig']['Memory'],'nano_cpus':details['HostConfig']['NanoCpus']}
            # Never reconfigure an existing set or introduce other members.
            initialization="try { const s=rs.status(); if(s.set!=='role-rs'||s.members.length!==1||s.members[0].name!=='serving-mongodb:27017') throw new Error('Unexpected private replica set'); } catch(e) { if(e.code!==94) throw e; const r=rs.initiate({_id:'role-rs',members:[{_id:0,host:'serving-mongodb:27017'}]}); if(!r.ok) throw new Error(JSON.stringify(r)); }"
            code=subprocess.run(['docker','exec',CONTAINER,'mongosh','--quiet','--eval',initialization],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert code==0,'Private replica-set initialization failed'
            deadline=time.monotonic()+180
            while True:
                code=subprocess.run(['docker','exec',CONTAINER,'mongosh','--quiet','--eval',
                    "quit(db.hello().isWritablePrimary ? 0 : 3)"],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
                if code==0:break
                assert time.monotonic()<deadline,'Private MongoDB primary not ready within declared setup limit'
                time.sleep(2)
            before=set((experiment/'serving_checks').glob('*/mongodb_validation.json'))
            container='news-role-benchmark-worker-mongodb-facts-'+uuid4().hex[:8]
            report['worker_container']=container
            code=subprocess.run(COMPOSE+['run','-T','--rm','--no-deps','--name',container,'mongo-worker','python',
                'benchmark/roles/mongo_fact_probe.py','--experiment','/project/data_artifacts/architecture_benchmark/'+experiment.name,
                '--origin',args.origin],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert code==0,'MongoDB fact probe failed; inspect lifecycle.log'
            found=set((experiment/'serving_checks').glob('*/mongodb_validation.json'))-before;assert len(found)==1
            proof=found.pop();value=json.loads(proof.read_text())
            assert value['status']=='passed' and value['core_sha256']==source
            assert value['business_source_unchanged'] and value['production_pointer_unchanged']
            assert set(value['modes'])=={'canonical','provisional'}
            assert all(value['native_transactions'][key] for key in
                ('uncommitted_hidden','commit_visible_to_new_snapshot','constraint_failure_rolled_back'))
            report.update(status='passed',worker_report=str(proof),worker_report_sha256=digest(proof))
        except BaseException as error:
            report.update(status='failed',error=repr(error));raise
        finally:
            subprocess.run(COMPOSE+['logs','--no-color','--tail','100',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            stop=subprocess.run(COMPOSE+['stop','--timeout','20',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            report['cleanup_exit_code']=stop.returncode
            report['baseline_image_unchanged']=image_id(BASE)==EXPECTED_BASE
            report['worker_image_unchanged']=image_id(IMAGE)==build['image_id']
            report['business_source_unchanged']=core_fingerprint()==source
            report['production_pointer_unchanged']=digest(pointer)==pointer_sha
            if stop.returncode or not all(report[key] for key in ('baseline_image_unchanged','worker_image_unchanged','business_source_unchanged','production_pointer_unchanged')):report['status']='invalid'
            report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(target/'service_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'service_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--origin',required=True)
    parser.add_argument('--build-queue',required=True);run(parser.parse_args())
