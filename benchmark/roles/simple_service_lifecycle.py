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

SPECS={'redis-broker':{
    'compose':'compose_redis_broker.yaml','profile':'redis-broker','service':'broker-redis','worker':'broker-worker',
    'image':'redis:7.4.2','server_memory':1024**3,'role':'P4',
    'probe':'redis_broker_probe.py','folder':'broker_checks','proof':'broker_validation.json',
    'proof_candidate':'redis-list-journal','candidate':'redis-broker-lifecycle',
    'flags':['journal_equal','kafka_journal_equal','legacy_journal_equal','replay_checked','input_unchanged',
             'consumer_crash_checked','producer_timeout_checked'],
    'scope':'Single-owner List controls with abrupt consumer exits and journal replay. No throughput or full pipeline claim.',
},'neo4j':{
    'compose':'compose_neo4j.yaml','profile':'neo4j','service':'serving-neo4j','worker':'neo4j-worker',
    'image':'neo4j:5.26.0-community','server_memory':1536*1024**2,
    'probe':'neo4j_graph_probe.py','folder':'graph_checks','proof':'graph_validation.json',
    'proof_candidate':'neo4j-graph-control','candidate':'neo4j-graph-lifecycle',
    'flags':['normalized_facts_equal','queries_equal','transaction_rollback_checked','source_database_unchanged'],
    'scope':'Own Neo4j reported-geography graph, SQL equivalence and native transaction rollback functional gates; not a full event store, N5, Bolt or architecture selection.',
},'memcached':{
    'compose':'compose_memcached.yaml','profile':'memcached','service':'serving-memcached','worker':'memcached-worker',
    'image':'memcached:1.6.33-alpine','server_memory':1024**3,
    'probe':'memcached_probe.py','folder':'cache_checks','proof':'cache_validation.json',
    'proof_candidate':'memcached-query-control','candidate':'memcached-cache-lifecycle','role':'P5',
    'flags':['query_results_equal','generation_invalidation_checked','delayed_old_fill_checked',
             'eviction_miss_checked','native_ttl_checked','private_generations_unchanged','source_database_unchanged'],
    'scope':'Private Memcached generation-keyed query cache, full normalized Gold answers, delayed old fill, TTL and missing-item gates; not a durable store, production cache, N5 or role winner.',
},'redis-cache':{
    'compose':'compose_redis_cache.yaml','profile':'redis-cache','service':'serving-query-redis','worker':'redis-cache-worker',
    'image':'redis:7.4.2','server_memory':1024**3,
    'probe':'memcached_probe.py','probe_args':['--backend','redis'],
    'folder':'cache_checks','proof':'cache_validation.json',
    'proof_candidate':'redis-query-control','candidate':'redis-cache-lifecycle','role':'P5',
    'flags':['query_results_equal','generation_invalidation_checked','delayed_old_fill_checked',
             'eviction_miss_checked','native_ttl_checked','private_generations_unchanged','source_database_unchanged'],
    'scope':'Private disposable Redis query cache, same correctness workload as Memcached; not durable Gold storage, N5, cache latency comparison or role selection.',
}}


def image_id(name):
    return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def restart_broker(compose, details, proof, experiment, log):
    """Only the isolated P4 broker may be killed, by its original immutable ID."""
    ident = details['Id']
    def inspect_broker():
        item = json.loads(subprocess.check_output(['docker','inspect',ident],text=True))[0]
        labels = item['Config']['Labels']
        assert item['Id'] == ident and item['Image'] == details['Image']
        assert labels['com.docker.compose.project'] == 'news-role-benchmark'
        assert labels['com.docker.compose.service'] == 'broker-redis'
        assert item['Config']['Image'] == 'redis:7.4.2' and not item['HostConfig'].get('PortBindings')
        assert not item['State']['OOMKilled']
        return item

    checksum = digest(proof)
    def worker(phase, *extra):
        command = compose + ['run','-T','--rm','--no-deps','--name',
            'news-role-benchmark-worker-restart-'+uuid4().hex[:8], 'broker-worker',
            'python','benchmark/roles/broker_restart.py','--experiment',
            '/project/data_artifacts/architecture_benchmark/'+experiment.name,
            '--trial',proof.parent.name,'--proof-sha',checksum,'--phase',phase,*extra]
        subprocess.run(command,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT,check=True)

    worker('stage')
    stage = proof.parent/'restart_stage.json'
    stage_sha = digest(stage)
    staged = json.loads(stage.read_text())
    assert staged['status']=='awaiting_restart' and staged['proof_sha256']==checksum
    assert set(staged['profiles'])=={'1','512'}
    before = inspect_broker()
    assert before['State']['Running'] and before['State']['StartedAt']==details['State']['StartedAt']
    subprocess.run(['docker','kill','--signal','KILL',ident],check=True,stdout=log,stderr=subprocess.STDOUT)
    dead = inspect_broker()
    assert not dead['State']['Running'] and dead['State']['ExitCode']==137
    subprocess.run(compose+['up','-d','--no-recreate','--wait','--wait-timeout','180','broker-redis'],
                   cwd=ROOT,check=True,stdout=log,stderr=subprocess.STDOUT)
    after = inspect_broker()
    assert after['State']['Running'] and after['State']['StartedAt']!=before['State']['StartedAt']
    worker('verify','--stage-sha',stage_sha)
    validation = proof.parent/'restart_validation.json'
    result = json.loads(validation.read_text())
    assert result['status']=='passed' and result['stage_sha256']==stage_sha and digest(stage)==stage_sha
    assert result['proof_sha256']==checksum and digest(proof)==checksum
    assert set(result['profiles'])=={'1','512'}
    for size, profile in result['profiles'].items():
        assert profile['committed']==1000 and profile['replayed']==int(size)
        assert profile['boundary']==staged['profiles'][size]['boundary']
    return dict(exit_code=137, before=before['State']['StartedAt'], after=after['State']['StartedAt'],
                stage_sha256=stage_sha, validation_sha256=digest(validation), status='passed')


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
    name=spec.get('role','P3')+'-'+args.candidate+'-service-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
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
                '--origin',args.origin]+spec.get('probe_args',[]),cwd=ROOT,stdout=log,stderr=subprocess.STDOUT).returncode
            assert code==0,'Service functional probe failed; inspect lifecycle.log'
            found=set((experiment/spec['folder']).glob('*/'+spec['proof']))-previous;assert len(found)==1
            proof=found.pop();value=json.loads(proof.read_text())
            assert value['status']=='passed' and value['candidate']==spec['proof_candidate'] and value['core_sha256']==source
            assert value['business_source_unchanged'] and value['production_pointer_unchanged']
            assert all(value[key] is True for key in spec['flags'])
            if args.candidate == 'redis-broker':
                report['legacy_recovery_order_gate'] = value['legacy_recovery_order_gate']
                report['legacy_ranking_eligible'] = False
                report['broker_restart'] = restart_broker(compose,details,proof,experiment,log)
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
