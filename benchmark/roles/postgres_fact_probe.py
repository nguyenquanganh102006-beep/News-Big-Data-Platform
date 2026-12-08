"""Full typed Gold roundtrip and transaction rollback on private PostgreSQL."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path,PurePosixPath
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import duckdb
import psycopg
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest,freeze_harness
from serving_snapshot import canonical,export_duckdb,file_digest,pack,row_digest
from serving_postgres import restore,validate


def connect():
    return psycopg.connect(host='serving-postgres',dbname='role_serving',user='role_serving',
        password='role_benchmark_local_only',autocommit=True,connect_timeout=15,
        application_name='role_p3_fact_probe',options='-c statement_timeout=120000 -c lock_timeout=5000')


def synthetic_fixture(target):
    source=target/'synthetic.duckdb'
    with duckdb.connect(str(source)) as db:
        db.execute('CREATE TABLE canonical_probe(id BIGINT,body VARCHAR,payload JSON,urls VARCHAR[],ts TIMESTAMPTZ,deaths INTEGER)')
        db.execute("INSERT INTO canonical_probe VALUES (1,?,JSON 'null',?,TIMESTAMPTZ '2026-12-02 10:00:00+07',NULL),(2,'',NULL,NULL,NULL,0)",
            ['English\u2029Tiếng Việt',['https://example/a',None,'']])
        db.execute('CREATE VIEW canonical_probe_summary AS SELECT deaths,count(*) AS events FROM canonical_probe GROUP BY deaths')
    export_duckdb(source,target/'synthetic_fixture','canonical_')
    return target/'synthetic_fixture'


def rollback_fixture(target):
    directory=target/'rollback_fixture';directory.mkdir()
    objects=[]
    for name,value in (('canonical_a',1),('canonical_b','not an integer')):
        columns=[{'name':'value','sql_type':'INTEGER','nullable':True,'primary_key':False,'default_sql':None}]
        rows=[[pack(value)]];file=directory/(name+'.jsonl')
        file.write_text(canonical(rows[0])+'\n',encoding='utf-8')
        objects.append({'name':name,'source_kind':'BASE TABLE','columns':columns,'rows':1,
            'file':file.name,'file_sha256':file_digest(file),'logical_sha256':row_digest(columns,rows)})
    atomic_json(directory/'manifest.json',{'version':1,'namespace':'canonical_','objects':objects})
    return directory


def run(args):
    experiment=current(args.experiment).resolve()
    assert Path(args.origin).name==args.origin
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    primary=load_checked(experiment/'runs'/args.origin,source)
    fixture=experiment/'serving_fixtures'/args.origin
    prepared=json.loads((fixture/'fixture_validation.json').read_text())
    assert prepared['status']=='passed' and prepared['core_sha256']==source
    assert prepared['dataset_sha256']==primary['dataset_sha256']
    assert PurePosixPath(prepared['origin_trial'].replace('\\','/')).name==args.origin
    archived=json.loads((experiment/'runs'/args.origin/'artifact_archive.json').read_text())
    assert prepared['primary_archive_sha256']==archived['sha256']
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    name='P3-postgres-facts-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    report={'trial_id':name,'status':'running','candidate':'postgres-logical-fact-control','core_sha256':source,
        'origin_trial':args.origin,'dataset_sha256':primary['dataset_sha256'],'modes':{},
        'fixture_validation_sha256':digest(fixture/'fixture_validation.json'),
        'scope':'Actual PostgreSQL full typed Gold import/read and rollback functional gates; views materialized, no live event-writer, W6, crash durability or performance-selection claim',
        'harness_sha256':freeze_harness(target)}
    atomic_json(target/'postgres_validation.json',report)
    try:
        with connect() as connection:
            version=int(connection.execute('SHOW server_version_num').fetchone()[0])
            assert version==160006,'Pinned PostgreSQL 16.6 required'
            report['runtime']={'psycopg':psycopg.__version__,'server_version_num':version,
                'fsync':connection.execute('SHOW fsync').fetchone()[0],
                'full_page_writes':connection.execute('SHOW full_page_writes').fetchone()[0]}
            assert report['runtime']['fsync']==report['runtime']['full_page_writes']=='on'
            synthetic=synthetic_fixture(target);schema='role_p3_'+uuid4().hex
            report['synthetic']=restore(synthetic,connection,schema)
            with connect() as reader:validate(synthetic,reader,schema)
            report['separate_reader_saw_committed_synthetic']=True
            failed_schema='role_p3_'+uuid4().hex
            try:restore(rollback_fixture(target),connection,failed_schema)
            except psycopg.errors.InvalidTextRepresentation:pass
            else:raise AssertionError('Malformed integer unexpectedly imported')
            assert connection.execute('SELECT count(*) FROM pg_namespace WHERE nspname=%s',(failed_schema,)).fetchone()[0]==0
            report['rollback_removed_partial_schema']=True
            for mode in ('canonical','provisional'):
                directory=fixture/mode
                assert digest(directory/'manifest.json')==prepared['modes'][mode]['manifest_sha256']
                schema='role_p3_'+uuid4().hex
                report['modes'][mode]=restore(directory,connection,schema)
                with connect() as reader:validate(directory,reader,schema)
                atomic_json(target/'postgres_validation.json',report)
            report['status']='passed'
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(target/'postgres_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'postgres_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--origin',required=True);run(parser.parse_args())
