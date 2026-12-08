"""Private Redis AOF control: write, SIGKILL after ACK, restart, fresh readback."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import shutil
import subprocess
import sys
from uuid import uuid4

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,core_fingerprint,digest,freeze_harness
from hadoop_image_build import BASE,EXPECTED_BASE

COMPOSE=['docker','compose','-f','benchmark/roles/compose.yaml',
    '-f','benchmark/roles/compose_redis_serving.yaml','--profile','workers','--profile','redis-serving']
SERVICE='serving-redis'
CONTAINER='news-role-benchmark-serving-redis-1'


def image_id(name):
    return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def inspect():
    return json.loads(subprocess.check_output(['docker','inspect',CONTAINER],text=True))[0]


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
    name='P3-redis-service-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'trial_id':name,'status':'running','candidate':'redis-serving-fact-lifecycle','core_sha256':source,
        'harness_sha256':freeze_harness(target),'compose_sha256':digest(ROOT/'benchmark/roles/compose_redis_serving.yaml'),
        'scope':'Private single Redis AOF-always full typed facts and acknowledged-data SIGKILL/restart readback; native EXEC limitation explicit. Not in-flight writes, power loss, replication, live writer or store selection.'}
    atomic_json(target/'service_validation.json',report)
    with (target/'lifecycle.log').open('w',encoding='utf-8') as log:
        try:
            def ready():
                code=subprocess.run(COMPOSE+['up','-d','--wait','--wait-timeout','180',SERVICE],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
                assert code==0,'Private Redis did not become ready'
                details=inspect()
                assert details['Config']['Labels']['com.docker.compose.project']=='news-role-benchmark'
                assert details['Config']['Labels']['com.docker.compose.service']==SERVICE
                assert details['State']['Running'] and not details['State']['OOMKilled']
                assert details['Config']['Image']=='redis:7.4.2' and not details['HostConfig'].get('PortBindings')
                assert details['HostConfig']['NanoCpus']==10**9 and details['HostConfig']['Memory']==1024**3
                return details
            before=ready()
            report['service']={'id':before['Id'],'image_id':before['Image'],'started_at':before['State']['StartedAt'],
                'memory_limit':before['HostConfig']['Memory'],'nano_cpus':before['HostConfig']['NanoCpus']}
            previous=set((experiment/'serving_checks').glob('*/redis_stage.json'))
            def worker(arguments):
                container='news-role-benchmark-worker-redis-facts-'+uuid4().hex[:8]
                return subprocess.run(COMPOSE+['run','-T','--rm','--no-deps','--name',container,'redis-serving-worker',
                    'python','benchmark/roles/redis_fact_probe.py','--experiment',
                    '/project/data_artifacts/architecture_benchmark/'+experiment.name]+arguments,
                    cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert worker(['--phase','write','--origin',args.origin])==0,'Redis fact write failed'
            found=set((experiment/'serving_checks').glob('*/redis_stage.json'))-previous;assert len(found)==1
            stage=found.pop();stage_sha=digest(stage);value=json.loads(stage.read_text())
            assert value['status']=='awaiting_restart' and value['business_source_unchanged'] and value['production_pointer_unchanged']
            assert value['native']['exec_runtime_error_does_not_rollback']
            assert all(value['generation_gates'].values())
            assert len(value['generations'])==4
            report.update(stage_report=str(stage),stage_sha256=stage_sha)
            atomic_json(target/'service_validation.json',report)
            # The exact owned service has ACKed all writes and closed clients.
            live=inspect();assert live['Id']==before['Id'] and live['State']['Running']
            code=subprocess.run(['docker','kill','--signal','KILL',CONTAINER],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert code==0
            dead=inspect();assert not dead['State']['Running'] and dead['State']['ExitCode']==137 and not dead['State']['OOMKilled']
            restarted=ready()
            assert restarted['Id']==before['Id'] and restarted['Image']==before['Image']
            assert restarted['State']['StartedAt']!=before['State']['StartedAt']
            report['abrupt_restart']={'exit_code':dead['State']['ExitCode'],'same_container':True,
                'before_started_at':before['State']['StartedAt'],'after_started_at':restarted['State']['StartedAt']}
            assert digest(stage)==stage_sha
            assert worker(['--phase','verify','--target',stage.parent.relative_to(experiment).as_posix()])==0,'Redis restart readback failed'
            proof=stage.parent/'redis_validation.json';value=json.loads(proof.read_text())
            assert value['status']=='passed' and value['core_sha256']==source
            assert value['input_stage_sha256']==stage_sha and digest(stage)==stage_sha
            assert value['acknowledged_data_survived_restart'] and value['business_source_unchanged'] and value['production_pointer_unchanged']
            report.update(status='passed',worker_report=str(proof),worker_report_sha256=digest(proof))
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
            report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(target/'service_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'service_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--origin',required=True)
    run(parser.parse_args())
