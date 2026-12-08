"""Actual MongoDB full typed facts and native multi-document transaction gates."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path,PurePosixPath
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import pymongo
from pymongo import MongoClient,ReadPreference
from pymongo.errors import DuplicateKeyError
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest,freeze_harness
from serving_fixture_cases import synthetic_fixture
from serving_mongodb import restore,validate,check_database


def connect():
    return MongoClient('mongodb://serving-mongodb:27017/?replicaSet=role-rs&w=majority&journal=true&wtimeoutMS=15000',
        appname='role_p3_fact_probe',serverSelectionTimeoutMS=15000,connectTimeoutMS=15000,socketTimeoutMS=120000)


def native_transactions(client):
    database='role_p3_'+uuid4().hex;check_database(database)
    db=client[database]
    for name in ('events','links','reviews'):db.create_collection(name)
    db.events.insert_one({'_id':'event','fatalities':None,'country':'VN'})
    db.reviews.insert_one({'_id':'review','status':'pending'})

    def snapshot(reader):
        target=reader[database]
        with reader.start_session() as session:
            with session.start_transaction(read_concern=ReadConcern('snapshot'),read_preference=ReadPreference.PRIMARY):
                return {'fatalities':target.events.find_one({'_id':'event'},session=session)['fatalities'],
                    'links':target.links.count_documents({},session=session),
                    'review':target.reviews.find_one({'_id':'review'},session=session)['status']}

    old={'fatalities':None,'links':0,'review':'pending'}
    new={'fatalities':7,'links':1,'review':'linked'}
    with connect() as reader:
        assert snapshot(reader)==old
        with client.start_session() as session:
            with session.start_transaction(read_concern=ReadConcern('snapshot'),
                    write_concern=WriteConcern(w='majority',j=True,wtimeout=15000)):
                db.events.update_one({'_id':'event'},{'$set':{'fatalities':7}},session=session)
                db.links.insert_one({'_id':'link','event_id':'event','article_key':'article'},session=session)
                db.reviews.update_one({'_id':'review'},{'$set':{'status':'linked'}},session=session)
                assert snapshot(reader)==old,'Uncommitted event/link/review escaped transaction'
        assert snapshot(reader)==new,'New snapshot did not see committed native transaction'
        try:
            with client.start_session() as session:
                with session.start_transaction(read_concern=ReadConcern('snapshot'),
                        write_concern=WriteConcern(w='majority',j=True,wtimeout=15000)):
                    db.events.update_one({'_id':'event'},{'$set':{'fatalities':999}},session=session)
                    db.reviews.update_one({'_id':'review'},{'$set':{'status':'corrupt'}},session=session)
                    # The existing native _id constraint aborts real writes.
                    db.links.insert_one({'_id':'link','event_id':'event','article_key':'duplicate'},session=session)
        except DuplicateKeyError:pass
        else:raise AssertionError('Native duplicate-key write unexpectedly succeeded')
        assert snapshot(reader)==new,'Aborted native transaction left partial state'
    return {'database':database,'uncommitted_hidden':True,'commit_visible_to_new_snapshot':True,
        'constraint_failure_rolled_back':True,
        'scope':'Actual native event/link/review writes in one-node replica-set transactions; not failover or power-loss durability'}


def run(args):
    experiment=current(args.experiment).resolve();assert Path(args.origin).name==args.origin
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256'];assert core_fingerprint()==source
    primary=load_checked(experiment/'runs'/args.origin,source)
    fixture=experiment/'serving_fixtures'/args.origin
    prepared=json.loads((fixture/'fixture_validation.json').read_text())
    assert prepared['status']=='passed' and prepared['core_sha256']==source
    assert prepared['dataset_sha256']==primary['dataset_sha256']
    assert PurePosixPath(prepared['origin_trial'].replace('\\','/')).name==args.origin
    archive=json.loads((experiment/'runs'/args.origin/'artifact_archive.json').read_text())
    assert prepared['primary_archive_sha256']==archive['sha256']
    name='P3-mongodb-facts-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'trial_id':name,'status':'running','candidate':'mongodb-document-fact-control','core_sha256':source,
        'origin_trial':args.origin,'dataset_sha256':primary['dataset_sha256'],'modes':{},
        'harness_sha256':freeze_harness(target),'fixture_validation_sha256':digest(fixture/'fixture_validation.json'),
        'scope':'Actual full tagged typed document facts plus native synthetic multi-document commit/rollback gates. One-node replica set; not HA, full live Gold writer, W6 or performance selection.'}
    atomic_json(target/'mongodb_validation.json',report)
    try:
        with connect() as client:
            assert pymongo.__version__=='4.11.3'
            concern=client.write_concern.document
            assert concern['w']=='majority' and concern['j'] is True
            build=client.admin.command('buildInfo');status=client.admin.command('replSetGetStatus')
            assert build['version']=='7.0.16' and status['set']=='role-rs' and len(status['members'])==1
            assert status['members'][0]['name']=='serving-mongodb:27017' and status['members'][0]['state']==1
            report['runtime']={'server_version':build['version'],'pymongo':pymongo.__version__,
                'replica_set':status['set'],'members':1,'write_concern':concern,
                'worker_limits':{name:(Path('/sys/fs/cgroup')/name).read_text().strip() for name in ('cpu.max','memory.max')}}
            quota,period=report['runtime']['worker_limits']['cpu.max'].split();assert int(quota)==int(period)
            assert int(report['runtime']['worker_limits']['memory.max'])==3584*1024**2
            report['native_transactions']=native_transactions(client)
            directory=synthetic_fixture(target);database='role_p3_'+uuid4().hex
            report['synthetic_facts']=restore(directory,client,database)
            with connect() as reader:validate(directory,reader,database)
            for mode in ('canonical','provisional'):
                directory=fixture/mode
                assert digest(directory/'manifest.json')==prepared['modes'][mode]['manifest_sha256']
                database='role_p3_'+uuid4().hex
                report['modes'][mode]=dict(restore(directory,client,database),database=database)
                with connect() as reader:validate(directory,reader,database)
                atomic_json(target/'mongodb_validation.json',report)
            report['status']='passed'
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(target/'mongodb_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'mongodb_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--origin',required=True)
    run(parser.parse_args())
