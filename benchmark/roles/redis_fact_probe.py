"""Write/verify private Redis facts around a coordinator-owned SIGKILL restart."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path,PurePosixPath
import shutil
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import duckdb
import redis
from redis.exceptions import ResponseError
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest,freeze_harness
from serving_fixture_cases import synthetic_fixture
from serving_snapshot import export_duckdb
from serving_redis import prefix,stage,validate,publish,read_current


def connect():
    return redis.Redis(host='serving-redis',port=6379,db=0,decode_responses=True,
        socket_connect_timeout=15,socket_timeout=120,health_check_interval=30)


def environment(client):
    fields=('appendonly','appendfsync','no-appendfsync-on-rewrite','save','maxmemory-policy','maxmemory')
    config={name:client.config_get(name)[name] for name in fields}
    assert config['appendonly']=='yes' and config['appendfsync']=='always' and config['save']==''
    assert config['no-appendfsync-on-rewrite']=='no'
    assert config['maxmemory-policy']=='noeviction' and int(config['maxmemory'])==512*1024**2
    server=client.info('server');assert server['redis_version']=='7.4.2'
    persistence=client.info('persistence');assert persistence['aof_enabled']==1 and persistence['aof_last_write_status']=='ok'
    limits={name:(Path('/sys/fs/cgroup')/name).read_text().strip() for name in ('cpu.max','memory.max')}
    quota,period=limits['cpu.max'].split();assert int(quota)==int(period)
    assert int(limits['memory.max'])==4*1024**3
    return {'redis':server['redis_version'],'redis_py':redis.__version__,'config':config,
        'aof_current_size':persistence['aof_current_size'],'worker_limits':limits}


def native_fixture(client):
    namespace='role:p3:'+uuid4().hex;prefix(namespace,'0'*32)
    root=namespace+':native'
    client.hset(root+':event',mapping={'fatalities':'unknown'})
    client.hset(root+':review',mapping={'status':'pending'})
    with client.pipeline(transaction=True) as pipeline:
        pipeline.hset(root+':event',mapping={'fatalities':'7'})
        pipeline.sadd(root+':links','article')
        pipeline.hset(root+':review',mapping={'status':'linked'})
        with connect() as reader:
            assert reader.hgetall(root+':event')=={'fatalities':'unknown'}
            assert not reader.smembers(root+':links')
        pipeline.execute()
    assert client.hgetall(root+':event')=={'fatalities':'7'}
    assert client.smembers(root+':links')=={'article'}
    assert client.hgetall(root+':review')=={'status':'linked'}
    # Redis runtime EXEC errors DO NOT roll back other successful commands.
    client.set(root+':wrongtype','string')
    with client.pipeline(transaction=True) as pipeline:
        pipeline.hset(root+':event',mapping={'fatalities':'999'})
        pipeline.sadd(root+':wrongtype','invalid')
        pipeline.hset(root+':review',mapping={'status':'runtime_error_fixture'})
        replies=pipeline.execute(raise_on_error=False)
    assert len(replies)==3 and isinstance(replies[1],ResponseError)
    expected={'event':{'fatalities':'999'},'links':['article'],
        'review':{'status':'runtime_error_fixture'},'wrongtype':'string'}
    verify_native(client,namespace,expected)
    return {'namespace':namespace,'expected':expected,'queued_writes_hidden':True,
        'normal_exec_visible':True,'exec_runtime_error_does_not_rollback':True,
        'scope':'Deliberately unpublished synthetic keys demonstrate native EXEC behavior; no real accident is changed'}


def verify_native(client,namespace,expected):
    prefix(namespace,'0'*32);root=namespace+':native'
    actual={'event':client.hgetall(root+':event'),'links':sorted(client.smembers(root+':links')),
        'review':client.hgetall(root+':review'),'wrongtype':client.get(root+':wrongtype')}
    assert actual==expected,'Native acknowledged Redis fixture differs'


def write(args):
    experiment=current(args.experiment).resolve();assert Path(args.origin).name==args.origin
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256'];assert core_fingerprint()==source
    primary=load_checked(experiment/'runs'/args.origin,source)
    fixtures=experiment/'serving_fixtures'/args.origin
    prepared=json.loads((fixtures/'fixture_validation.json').read_text())
    assert prepared['status']=='passed' and prepared['core_sha256']==source
    assert prepared['dataset_sha256']==primary['dataset_sha256']
    assert PurePosixPath(prepared['origin_trial'].replace('\\','/')).name==args.origin
    archive=json.loads((experiment/'runs'/args.origin/'artifact_archive.json').read_text())
    assert prepared['primary_archive_sha256']==archive['sha256']
    name='P3-redis-facts-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'trial_id':name,'status':'running','candidate':'redis-kv-fact-control','core_sha256':source,
        'origin_trial':args.origin,'dataset_sha256':primary['dataset_sha256'],'generations':[],
        'harness_sha256':freeze_harness(target),'production_pointer_sha256':pointer_sha,
        'fixture_validation_sha256':digest(fixtures/'fixture_validation.json'),
        'scope':'Typed immutable KV facts plus native EXEC limitation and acknowledged-data restart control; not a full Gold writer, query benchmark, HA or power-loss proof'}
    try:
        with connect() as client:
            report['runtime_before_restart']=environment(client)
            report['native']=native_fixture(client)
            def remember(directory,namespace,generation,current):
                report['generations'].append({'fixture':directory.relative_to(experiment).as_posix(),
                    'fixture_manifest_sha256':digest(directory/'manifest.json'),'namespace':namespace,
                    'generation':generation,'current':current})
            directory=synthetic_fixture(target);namespace='role:p3:'+uuid4().hex;first=uuid4().hex
            stage(directory,client,namespace,first);publish(directory,client,namespace,first)
            remember(directory,namespace,first,False)
            # Change a separate synthetic source; keep the first fixture/source immutable.
            changed=target/'synthetic_updated.duckdb';shutil.copy2(target/'synthetic.duckdb',changed)
            with duckdb.connect(str(changed)) as db:
                db.execute("UPDATE canonical_probe SET deaths=7,ts=TIMESTAMPTZ '2026-12-02 10:00:00.123456+07' WHERE id=1")
            updated=target/'synthetic_updated_fixture';export_duckdb(changed,updated,'canonical_')
            second=uuid4().hex;stage(updated,client,namespace,second);publish(updated,client,namespace,second,1)
            remember(updated,namespace,second,True)
            before=read_current(client,namespace)
            try:publish(directory,client,namespace,first,1)
            except ValueError as error:assert 'revision conflict' in str(error)
            else:raise AssertionError('Stale Redis publisher overwrote current generation')
            incomplete=uuid4().hex;root=prefix(namespace,incomplete)
            assert client.set(root+':claim','incomplete',nx=True)
            client.hset(root+':rows',mapping={'incomplete:000000000000':'[]'})
            try:publish(updated,client,namespace,incomplete,before['revision'])
            except ValueError as error:assert 'no complete manifest' in str(error)
            else:raise AssertionError('Incomplete Redis generation was published')
            assert read_current(client,namespace)==before
            validate(directory,client,namespace,first)
            report['generation_gates']={'changed_facts_published':True,'old_generation_readable':True,
                'stale_publish_rejected':True,'incomplete_generation_hidden':True}
            for mode in ('canonical','provisional'):
                directory=fixtures/mode
                assert digest(directory/'manifest.json')==prepared['modes'][mode]['manifest_sha256']
                namespace='role:p3:'+uuid4().hex;generation=uuid4().hex
                stage(directory,client,namespace,generation);publish(directory,client,namespace,generation)
                remember(directory,namespace,generation,True)
            report['runtime_after_writes']=environment(client)
            report['status']='awaiting_restart'
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        atomic_json(target/'redis_stage.json',report)
    print(json.dumps({'report':str(target/'redis_stage.json'),'status':report['status']}),flush=True)


def verify(args):
    experiment=current(args.experiment).resolve()
    target=(experiment/args.target).resolve();assert target.parent==experiment/'serving_checks'
    source=target/'redis_stage.json';stage_sha=digest(source);report=json.loads(source.read_text())
    assert report['status']=='awaiting_restart' and report['core_sha256']==core_fingerprint()
    try:
        with connect() as client:
            report['runtime_after_restart']=environment(client)
            verify_native(client,report['native']['namespace'],report['native']['expected'])
            for entry in report['generations']:
                directory=(experiment/entry['fixture']).resolve();assert directory.is_relative_to(experiment)
                assert digest(directory/'manifest.json')==entry['fixture_manifest_sha256']
                validate(directory,client,entry['namespace'],entry['generation'])
                if entry['current']:assert read_current(client,entry['namespace'])['generation']==entry['generation']
            report.update(status='passed',acknowledged_data_survived_restart=True,input_stage_sha256=stage_sha)
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=report['core_sha256']==core_fingerprint()
        report['production_pointer_unchanged']=digest(ROOT/'data_artifacts/dashboard_current.json')==report['production_pointer_sha256']
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(target/'redis_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'redis_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--origin');parser.add_argument('--target');parser.add_argument('--phase',choices=['write','verify'],required=True)
    args=parser.parse_args()
    if args.phase=='write':
        if not args.origin:parser.error('write phase requires --origin')
        write(args)
    else:
        if not args.target:parser.error('verify phase requires --target')
        verify(args)
