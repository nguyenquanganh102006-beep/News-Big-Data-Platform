"""Serial P2 smoke on the already-built private Hadoop image.

Runs actual format/layout/Delta probes, always stopping only the two owned HDFS
services. A passing smoke is not a P2 selection or a whole-pipeline benchmark.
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
from experiment import current,core_fingerprint,digest,freeze_harness
from hadoop_image_build import BASE,EXPECTED_BASE,IMAGE

COMPOSE=['docker','compose','-f','benchmark/roles/compose_hadoop.yaml','--profile','workers']
SERVICES=['namenode','datanode']


def jobs(dataset):
    common=['--dataset',dataset]
    return ([{'name':'format_'+kind,'script':'format_trial.py','args':common+['--format',kind],
              'directory':'format_checks','report':'format_validation.json'} for kind in ('parquet','avro','orc')]
            +[{'name':'layout_'+backend,'script':'layout_trial.py','args':common+['--backend',backend],
               'directory':'layout_checks','report':'layout_validation.json'} for backend in ('local','hdfs')]
            +[{'name':'hdfs_restart_read','script':'hdfs_recovery_probe.py','args':[],
               'directory':'layout_checks','report':'recovery_validation.json'}]
            +[{'name':'delta','script':'delta_probe.py','args':common+['--limit','0'],
               'directory':'table_checks','report':'table_validation.json'}])


def image_id(name):
    return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def check_build(experiment,queue):
    path=(experiment/queue).resolve()
    if path.parent!=experiment:raise ValueError('Build queue escaped experiment')
    state=json.loads(path.read_text())
    if state['phase']!='gate_queue_complete_remaining_plan_pending':raise ValueError('Hadoop utility queue is not complete')
    selected=state['steps']['build_hadoop_image']
    proof=Path(selected['evidence']['path']).resolve()
    if selected['status']!='passed' or not proof.is_relative_to(experiment.parent/'tools'):
        raise ValueError('Invalid Hadoop build proof')
    if digest(proof)!=selected['evidence']['sha256']:raise ValueError('Hadoop build proof changed')
    build=json.loads(proof.read_text())
    if build['status']!='passed' or build['image']!=IMAGE or image_id(IMAGE)!=build['image_id']:
        raise ValueError('Hadoop image differs from passed build')
    if image_id(BASE)!=EXPECTED_BASE:raise ValueError('Baseline image changed')
    for name,checksum in build['source_files'].items():
        source=(Path(__file__).parent/name).resolve()
        if not source.is_relative_to(Path(__file__).parent) or digest(source)!=checksum:
            raise ValueError('Hadoop image source changed')
    return proof,build


def run(args):
    experiment=current(args.experiment).resolve()
    if Path(args.dataset).name!=args.dataset:raise ValueError('Invalid dataset')
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    ancestors={item.pid for item in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        value=json.loads(marker.read_text())
        if not isinstance(value,dict) or not value.get('pid_creation'):continue
        try:
            process=psutil.Process(value['pid'])
            if process.pid not in ancestors and process.create_time()==value['pid_creation']:
                if 'benchmark/roles/gate_queue.py' in ' '.join(process.cmdline()).replace('\\','/'):
                    raise RuntimeError('Another measured queue is live')
        except psutil.NoSuchProcess:pass
    assert not subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
    assert shutil.disk_usage(experiment).free>=8*1024**3,'Insufficient host space for P2 smoke'
    proof,build=check_build(experiment,args.build_queue)
    name='P2-smoke-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'p2_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    repetition=getattr(args,'repetition',0)
    seed=getattr(args,'seed',20261202)
    sweep=getattr(args,'shard_sweep',False)
    if sweep:
        from shard_sweep import cases
        specifications=cases(args.dataset,repetition,seed)
    else:
        specifications=jobs(args.dataset)
    if repetition and not sweep:
        rng=random.Random(seed+repetition)
        formats=specifications[:3];layouts=specifications[3:5]
        rng.shuffle(formats);rng.shuffle(layouts)
        specifications=formats+layouts+specifications[5:]
    report={'id':name,'status':'running','engine':'p2-component-smoke','dataset':args.dataset,
        'repetition':repetition,'order_seed':seed,'case_order':[spec['name'] for spec in specifications],
        'core_sha256':source,'image_id':build['image_id'],'build_proof_sha256':digest(proof),'steps':[],
        'scope':'Functional format/layout/Delta and clean DataNode restart on one host; no N5, full NLP replay, abrupt in-flight failure, HA or P2 selection claim',
        'compose_sha256':digest(ROOT/'benchmark/roles/compose_hadoop.yaml'),
        'harness_sha256':freeze_harness(target)}
    if sweep:
        report.update(engine='p2-shard-sweep',scope='Matched Parquet file size trials on local volume and single-node HDFS. No Delta, recovery or pipeline selection.')
    atomic_json(target/'component_validation.json',report)
    with (target/'lifecycle.log').open('w',encoding='utf-8') as log:
        try:
            up=subprocess.run(COMPOSE+['up','-d','--wait','--wait-timeout','240']+SERVICES,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            assert up.returncode==0,'Private HDFS services did not become ready'
            for service in SERVICES:
                details=json.loads(subprocess.check_output(['docker','inspect','news-role-benchmark-'+service+'-1'],text=True))[0]
                assert details['Image']==build['image_id']
                assert details['Config']['Labels']['com.docker.compose.project']=='news-role-benchmark'
                assert details['Config']['Labels']['com.docker.compose.service']==service
            for spec in specifications:
                assert shutil.disk_usage(experiment).free>=8*1024**3,'Insufficient host space before next P2 component'
                extra=['--repetition',str(repetition)] if spec['script'] in ('format_trial.py','layout_trial.py') else []
                if spec['name']=='hdfs_restart_read':
                    prior=next(item for item in report['steps'] if item['name']=='layout_hdfs' and item['status']=='passed')
                    origin=Path(prior['report'])
                    assert digest(origin)==prior['report_sha256']
                    container_name='news-role-benchmark-datanode-1'
                    before_node=json.loads(subprocess.check_output(['docker','inspect',container_name],text=True))[0]
                    assert before_node['State']['Running'] and before_node['Image']==build['image_id']
                    stopped=subprocess.run(COMPOSE+['stop','--timeout','20','datanode'],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
                    assert stopped.returncode==0,'DataNode did not stop'
                    down=json.loads(subprocess.check_output(['docker','inspect',container_name],text=True))[0]
                    assert not down['State']['Running'],'DataNode remains live after stop'
                    restarted=subprocess.run(COMPOSE+['up','-d','--wait','--wait-timeout','240','datanode'],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
                    assert restarted.returncode==0,'DataNode did not become ready after restart'
                    after_node=json.loads(subprocess.check_output(['docker','inspect',container_name],text=True))[0]
                    assert after_node['State']['Running'] and after_node['Image']==build['image_id']
                    assert after_node['State']['StartedAt']!=before_node['State']['StartedAt'],'No actual DataNode restart observed'
                    report['datanode_restart']={'before_id':before_node['Id'],'after_id':after_node['Id'],
                        'before_started_at':before_node['State']['StartedAt'],'after_started_at':after_node['State']['StartedAt'],
                        'stopped_state_observed':True,'clean_restart':True}
                    extra=['--origin-layout-report','/project/data_artifacts/architecture_benchmark/'+experiment.name+'/'+origin.relative_to(experiment).as_posix(),
                           '--origin-sha256',prior['report_sha256']]
                before=set((experiment/spec['directory']).glob('*/'+spec['report']))
                container='news-role-benchmark-worker-p2-'+spec['name']+'-'+uuid4().hex[:8]
                step={'name':spec['name'],'container':container,'status':'running'};report['steps'].append(step)
                atomic_json(target/'component_validation.json',report)
                command=COMPOSE+['run','-T','--rm','--no-deps','--name',container,'layout-worker','python',
                    'benchmark/roles/'+spec['script'],'--experiment','/project/data_artifacts/architecture_benchmark/'+experiment.name]+spec['args']+extra
                completed=subprocess.run(command,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
                step['exit_code']=completed.returncode
                if completed.returncode:step['status']='failed'
                assert completed.returncode==0,'P2 smoke failed: '+spec['name']
                found=set((experiment/spec['directory']).glob('*/'+spec['report']))-before
                assert len(found)==1,'Missing or ambiguous P2 result'
                output=found.pop();value=json.loads(output.read_text())
                assert value['status']=='passed' and value['core_sha256']==source
                assert value['dataset']==args.dataset,'Probe used another dataset'
                assert value['business_source_unchanged']
                if value.get('production_pointer_unchanged') is False:raise ValueError('Probe changed dashboard pointer')
                step.update(status='passed',report=str(output),report_sha256=digest(output))
                atomic_json(target/'component_validation.json',report)
            if sweep:
                from shard_sweep import validate
                children=[]
                for step in report['steps']:
                    child=Path(step['report'])
                    assert digest(child)==step['report_sha256']
                    children.append(json.loads(child.read_bytes()))
                report['files_by_limit']=validate(children,repetition)
            report['status']='passed'
        except BaseException as error:report.update(status='failed',error=repr(error));raise
        finally:
            subprocess.run(COMPOSE+['logs','--no-color','--tail','100']+SERVICES,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            stopped=subprocess.run(COMPOSE+['stop','--timeout','20','datanode','namenode'],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            report['cleanup_exit_code']=stopped.returncode
            report['baseline_image_unchanged']=image_id(BASE)==EXPECTED_BASE
            report['business_source_unchanged']=core_fingerprint()==source
            report['production_pointer_unchanged']=digest(pointer)==pointer_sha
            if stopped.returncode or not all(report[key] for key in ('baseline_image_unchanged','business_source_unchanged','production_pointer_unchanged')):
                report['status']='invalid'
            report['finished_at']=datetime.now(timezone.utc).isoformat()
            atomic_json(target/'component_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'component_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True)
    parser.add_argument('--build-queue',default='p1_hadoop_utilities_v3.json')
    parser.add_argument('--dataset',default='W0-500-s20261201-dated-v1')
    parser.add_argument('--repetition',type=int,default=0);parser.add_argument('--seed',type=int,default=20261202)
    parser.add_argument('--shard-sweep',action='store_true')
    args=parser.parse_args()
    if args.repetition<0:parser.error('repetition must be nonnegative')
    run(args)
