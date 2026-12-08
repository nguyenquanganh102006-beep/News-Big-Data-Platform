"""Own-service lifecycle for the functional YARN gate, always stopping services.

Only named news-role-benchmark Hadoop services are managed. Volumes and original
data remain intact. The baseline image is verified before/after; no main switch.
"""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,digest,core_fingerprint
from hadoop_image_build import BASE,EXPECTED_BASE,IMAGE

COMPOSE=['docker','compose','-f','benchmark/roles/compose_hadoop.yaml','--profile','utilities','--profile','workers']
SERVICES=['namenode','datanode','resourcemanager','nodemanager']


def image_id(name):return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def run(args):
    experiment=current(args.experiment).resolve()
    ancestors={process.pid for process in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        state=json.loads(marker.read_text())
        if not isinstance(state,dict) or not state.get('pid_creation'):continue
        try:
            process=psutil.Process(state['pid'])
            if process.create_time()!=state['pid_creation'] or process.pid in ancestors:continue
            if 'benchmark/roles/gate_queue.py' in ' '.join(process.cmdline()).replace('\\','/'):
                raise RuntimeError('Another benchmark queue is live')
        except psutil.NoSuchProcess:pass
    assert not subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
    state_path=(experiment/args.build_queue).resolve();assert state_path.parent==experiment
    state=json.loads(state_path.read_text())
    record=state['steps']['build_hadoop_image'];assert record['status']=='passed'
    proof_path=Path(record['evidence']['path']).resolve()
    assert proof_path.is_relative_to(experiment.parent/'tools') and digest(proof_path)==record['evidence']['sha256']
    build=json.loads(proof_path.read_text());assert build['status']=='passed' and build['image']==IMAGE
    assert image_id(IMAGE)==build['image_id'] and image_id(BASE)==EXPECTED_BASE
    for file,checksum in build['source_files'].items():
        path=(Path(__file__).parent/file).resolve();assert path.is_relative_to(Path(__file__).parent)
        assert digest(path)==checksum,'Image source/config changed after build'
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    name='P1-hadoop-utility-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'utility_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'id':name,'status':'running','engine':'hadoop-utility-lifecycle','core_sha256':source,
        'image_id':build['image_id'],'image_build_proof':str(proof_path),'image_build_sha256':digest(proof_path),
        'scope':'Functional single-host HDFS/YARN example with cleanup; no NLP/performance/HA or role selection claim'}
    started=False
    with (target/'lifecycle.log').open('w',encoding='utf-8') as log:
        try:
            started=True
            up=subprocess.run(COMPOSE+['up','-d','--wait','--wait-timeout','240']+SERVICES,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            assert up.returncode==0,'Own Hadoop services did not become ready'
            containers=[]
            for service in SERVICES:
                container='news-role-benchmark-'+service+'-1'
                details=json.loads(subprocess.check_output(['docker','inspect',container],text=True))[0]
                labels=details['Config']['Labels']
                assert labels['com.docker.compose.project']=='news-role-benchmark' and labels['com.docker.compose.service']==service
                assert details['Image']==build['image_id']
                containers.append({'id':details['Id'],'name':container,'image_id':details['Image'],
                    'memory_limit':details['HostConfig']['Memory'],'nano_cpus':details['HostConfig']['NanoCpus']})
            report['services']=containers
            before=set((experiment/'utility_checks').glob('*/utility_validation.json'))
            container='news-role-benchmark-worker-yarn-'+uuid4().hex[:10]
            report['worker_container']=container
            completed=subprocess.run(COMPOSE+['run','-T','--rm','--no-deps','--name',container,'layout-worker','python',
                'benchmark/roles/yarn_probe.py','--experiment','/project/data_artifacts/architecture_benchmark/'+experiment.name],
                cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            assert completed.returncode==0,'YARN worker failed; inspect lifecycle.log and its utility report'
            found=set((experiment/'utility_checks').glob('*/utility_validation.json'))-before
            assert len(found)==1
            worker=found.pop();value=json.loads(worker.read_text())
            assert value['status']=='passed' and value['engine']=='yarn' and value['core_sha256']==source
            assert value['business_source_unchanged'] and value['production_pointer_unchanged']
            report.update(status='passed',worker_report=str(worker),worker_report_sha256=digest(worker))
        except BaseException as error:report.update(status='failed',error=repr(error));raise
        finally:
            if started:
                subprocess.run(COMPOSE+['logs','--no-color','--tail','150']+SERVICES,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
                stopped=subprocess.run(COMPOSE+['stop','--timeout','20','nodemanager','resourcemanager','datanode','namenode'],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
                report['cleanup_exit_code']=stopped.returncode
                if stopped.returncode:report['status']='failed'
            report['baseline_image_unchanged']=image_id(BASE)==EXPECTED_BASE
            report['production_pointer_unchanged']=digest(pointer)==pointer_sha
            report['business_source_unchanged']=core_fingerprint()==source
            if not all(report[key] for key in ('baseline_image_unchanged','production_pointer_unchanged','business_source_unchanged')):report['status']='invalid'
            atomic_json(target/'lifecycle_validation.json',report)
            print(json.dumps({'id':name,'status':report['status']}),flush=True)
    assert report['status']=='passed'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--build-queue',default='p1_hadoop_utilities.json')
    run(parser.parse_args())
