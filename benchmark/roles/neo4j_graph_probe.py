"""Native graph import/traversal and transaction rollback against SQL facts."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import shutil
import sys
import time
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import duckdb
from a2.config import atomic_json
from artifact_io import export_evidence
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest,freeze_harness
from neo4j_graph import Client,CypherError,wire,graph_facts,import_graph,validate_graph,SQL_QUERIES,CYPHER_QUERIES
from query_pack import prepare
from serving_snapshot import canonical


def rollback_gate(client):
    run=uuid4().hex
    client.query('CREATE (:RoleBenchEvent {run_id:$run,event_id:"existing",total_fatalities:7})',{'run':run})
    try:
        client.commit([
            {'statement':'MATCH (e:RoleBenchEvent {run_id:$run,event_id:"existing"}) SET e.total_fatalities=999','parameters':{'run':run}},
            {'statement':'CREATE (:RoleBenchEvent {run_id:$run,event_id:"new"})','parameters':{'run':run}},
            {'statement':'CREATE (:RoleBenchEvent {run_id:$run,event_id:"existing"})','parameters':{'run':run}},
        ])
    except CypherError as error:
        codes=[item['code'] for item in error.errors]
        assert any('ConstraintValidationFailed' in code for code in codes),codes
    else:raise AssertionError('Neo4j uniqueness violation did not abort transaction')
    assert client.query('MATCH (e:RoleBenchEvent {run_id:$run,event_id:"existing"}) RETURN e.total_fatalities',{'run':run})==[[7]]
    assert client.query('MATCH (e:RoleBenchEvent {run_id:$run,event_id:"new"}) RETURN count(e)',{'run':run})==[[0]]
    return {'run':run,'constraint_error_codes':codes,'earlier_update_rolled_back':True,'earlier_create_rolled_back':True}


def run(args):
    experiment=current(args.experiment).resolve();assert Path(args.origin).name==args.origin
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256'];assert core_fingerprint()==source
    primary=load_checked(experiment/'runs'/args.origin,source)
    source_db=experiment/'runs'/args.origin/'canonical.duckdb';source_sha=digest(source_db)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    name='P3-neo4j-graph-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work=Path('/work')/experiment.name/name;work.mkdir(parents=True,exist_ok=False)
    target=experiment/'graph_checks'/name
    report={'trial_id':name,'status':'running','candidate':'neo4j-graph-control','core_sha256':source,
        'origin_trial':args.origin,'dataset_sha256':primary['dataset_sha256'],'source_database_sha256':source_sha,
        'harness_sha256':freeze_harness(work),'graph_run':uuid4().hex,'ranking_eligible':False,
        'scope':'Canonical normalized article/event/reported-geography graph and equivalent SQL joins; not full Gold fields, a new matching algorithm, production query driver, N5 or primary store selection.',
        'transport':'Pinned 5.26 legacy transactional HTTP API functional control, not Bolt latency'}
    try:
        client=Client()
        components=client.query('CALL dbms.components() YIELD name,versions,edition RETURN name,versions[0],edition')
        assert any(row[1]=='5.26.0' and row[2]=='community' for row in components),components
        report['runtime']={'components':components,'worker_limits':{name:(Path('/sys/fs/cgroup')/name).read_text().strip()
            for name in ('cpu.max','memory.max')}}
        quota,period=report['runtime']['worker_limits']['cpu.max'].split();assert int(quota)==int(period)
        assert int(report['runtime']['worker_limits']['memory.max'])==3584*1024**2
        database=work/'normalized.duckdb';report['materialization']=prepare(source_db,database)
        facts=graph_facts(database);atomic_json(work/'graph_input.json',facts)
        started=time.perf_counter();import_graph(client,facts,report['graph_run'])
        report['graph_setup_seconds']=time.perf_counter()-started
        report['graph']=validate_graph(client,facts,report['graph_run']);report['normalized_facts_equal']=True
        report['query_diagnostics']={};answers={}
        with duckdb.connect(str(database),read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            for name,sql in SQL_QUERIES.items():
                started=time.perf_counter();expected=db.execute(sql).fetchall();sql_elapsed=time.perf_counter()-started
                expected=[[wire(value) for value in row] for row in expected]
                started=time.perf_counter();actual=client.query(CYPHER_QUERIES[name],{'run':report['graph_run']})
                http_elapsed=time.perf_counter()-started
                assert sorted(map(canonical,actual))==sorted(map(canonical,expected)),name
                answers[name]={'sql':expected,'cypher':actual}
                report['query_diagnostics'][name]={'rows':len(expected),'duckdb_execute_fetch_seconds':sql_elapsed,
                    'neo4j_http_roundtrip_decode_seconds':http_elapsed,
                    'scope':'One functional query each; caches not dropped, protocols differ; not a comparative performance conclusion'}
        atomic_json(work/'query_answers.json',answers)
        report['queries_equal']=True
        report['rollback']=rollback_gate(client);report['transaction_rollback_checked']=True
        report['status']='passed'
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        report['source_database_unchanged']=digest(source_db)==source_sha
        if not all(report[key] for key in ('business_source_unchanged','production_pointer_unchanged','source_database_unchanged')):report['status']='invalid'
        report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(work/'graph_validation.json',report)
        export_evidence(work,target)
        # Keep the existing measured artifact_io driver byte-identical.
        shutil.copy2(work/'graph_validation.json',target/'graph_validation.json')
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'graph_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--origin',required=True)
    run(parser.parse_args())
