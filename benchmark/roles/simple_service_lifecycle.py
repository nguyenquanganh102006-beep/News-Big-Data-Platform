"""Small single-service functional controls, serialized outside measurements.

Specs are a code-owned allowlist. No arbitrary service, image, executable or
production application can be selected through the CLI.
"""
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

SPECS={'neo4j':{
    'compose':'compose_neo4j.yaml','profile':'neo4j','service':'serving-neo4j','worker':'neo4j-worker',
    'image':'neo4j:5.26.0-community','server_memory':1536*1024**2,
    'probe':'neo4j_graph_probe.py','folder':'graph_checks','proof':'graph_validation.json',
    'proof_candidate':'neo4j-graph-control','candidate':'neo4j-graph-lifecycle',
    'flags':['normalized_facts_equal','queries_equal','transaction_rollback_checked','source_database_unchanged'],
    'scope':'Own Neo4j reported-geography graph, SQL equivalence and native transaction rollback functional gates; not a full event store, N5, Bolt or architecture selection.',
}}


def image_id(name):
    return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def run(args):
    spec=SPECS[args.candidate]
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
    compose=['docker','compose','-f','benchmark/roles/compose.yaml','-f','benchmark/roles/'+spec['compose'],
        '--profile','workers','--profile',spec['profile']]
    name='P3-'+args.candidate+'-service-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'trial_id':name,'status':'running','candidate':spec['candidate'],'core_sha256':source,
        'scope':spec['scope'],'harness_sha256':freeze_harness(target),
        'compose_sha256':digest(ROOT/'benchmark/roles'/spec['compose'])}
    atomic_json(target/'service_validation.json',report)
    with (target/'lifecycle.log').open('w',encoding='utf-8') as log:
        try:
            code=subprocess.run(compose+['up','-d','--wait','--wait-timeout','300',spec['service']],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert code==0,'Private service not ready'
            details=json.loads(subprocess.check_output(['docker','inspect','news-role-benchmark-'+spec['service']+'-1'],text=True))[0]
            assert details['Config']['Labels']['com.docker.compose.project']=='news-role-benchmark'
            assert details['Config']['Labels']['com.docker.compose.service']==spec['service']
            assert details['State']['Running'] and details['Config']['Image']==spec['image']
            assert not details['HostConfig'].get('PortBindings')
            assert details['HostConfig']['NanoCpus']==10**9 and details['HostConfig']['Memory']==spec['server_memory']
            report['service']={'id':details['Id'],'image_id':details['Image'],
                'memory_limit':details['HostConfig']['Memory'],'nano_cpus':details['HostConfig']['NanoCpus']}
            previous=set((experiment/spec['folder']).glob('*/'+spec['proof']))
            container='news-role-benchmark-worker-'+args.candidate+'-'+uuid4().hex[:8]
            report['worker_container']=container
            code=subprocess.run(compose+['run','-T','--rm','--no-deps','--name',container,spec['worker'],'python',
                'benchmark/roles/'+spec['probe'],'--experiment','/project/data_artifacts/architecture_benchmark/'+experiment.name,
                '--origin',args.origin],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert code==0,'Service functional probe failed; inspect lifecycle.log'
            found=set((experiment/spec['folder']).glob('*/'+spec['proof']))-previous;assert len(found)==1
            proof=found.pop();value=json.loads(proof.read_text())
            assert value['status']=='passed' and value['candidate']==spec['proof_candidate'] and value['core_sha256']==source
            assert value['business_source_unchanged'] and value['production_pointer_unchanged']
            assert all(value[key] is True for key in spec['flags'])
            report.update(status='passed',worker_report=str(proof),worker_report_sha256=digest(proof))
        except BaseException as error:
            report.update(status='failed',error=repr(error));raise
        finally:
            subprocess.run(compose+['logs','--no-color','--tail','100',spec['service']],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            stop=subprocess.run(compose+['stop','--timeout','20',spec['service']],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            report['cleanup_exit_code']=stop.returncode
            report['baseline_image_unchanged']=image_id(BASE)==EXPECTED_BASE
            report['business_source_unchanged']=core_fingerprint()==source
            report['production_pointer_unchanged']=digest(pointer)==pointer_sha
            if stop.returncode or not all(report[key] for key in ('baseline_image_unchanged','business_source_unchanged','production_pointer_unchanged')):report['status']='invalid'
            report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(target/'service_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'service_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--origin',required=True);parser.add_argument('--candidate',choices=sorted(SPECS),required=True)
    run(parser.parse_args())
