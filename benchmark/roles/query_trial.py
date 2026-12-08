"""DuckDB/PostgreSQL query core with 1/5/10 clients and optional atomic writes.

Uses a normalized private clone. This tests SQL/snapshot consistency, not the
production A2 cross-process immutable-publication path or browser latency.
"""
import argparse,json,sys,threading,time
from datetime import datetime,timezone
from pathlib import Path
from uuid import uuid4
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import duckdb
from a2.config import atomic_json
from artifact_io import export_evidence,hydrate_evidence
from experiment import core_fingerprint,digest,freeze_harness
from query_pack import QUERIES,prepare,results,logical_result


def run(args):
    trial=Path(args.trial).resolve()
    assert trial.is_relative_to((ROOT/'data_artifacts/architecture_benchmark').resolve())
    hydrate_evidence(trial)
    experiment=trial.parents[1]
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert source==core_fingerprint()
    source_db=trial/'canonical.duckdb'
    source_hash=digest(source_db)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_hash=digest(pointer)
    backend=getattr(args,'backend','duckdb')
    name='P0-query-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work=Path('/work')/experiment.name/name;work.mkdir(parents=True)
    database=work/'query.duckdb'
    report={'id':name,'status':'running','profile':'normalized-query-core','clients':args.clients,
            'rounds':args.rounds,'writes':args.writes,'source_sha256':source,'backend':backend,
            'repetition':getattr(args,'repetition',0),
            'source_database_sha256':source_hash,'ranking_eligible':False,
            'cache_scope':'Repeated SQL query core; filesystem caches not dropped; connection opening and fixture setup excluded. Not a cold-cache benchmark.',
            'scope':'Private normalized facts; DuckDB same-process or PostgreSQL server transactions; not full dashboard/native A2 publication performance',
            'harness_sha256':freeze_harness(work)}
    report['worker_limits']={name:(Path('/sys/fs/cgroup')/name).read_text().strip()
        for name in ('cpu.max','memory.max') if (Path('/sys/fs/cgroup')/name).exists()}
    report['setup']=prepare(source_db,database)
    if backend=='postgresql':
        from query_postgres import Backend
        store=Backend('role_w6_'+uuid4().hex)
        report['backend_setup']=store.setup(database)
        connect=store.connect
        report['isolation']='PostgreSQL REPEATABLE READ transaction per query pack'
    else:
        assert backend=='duckdb'
        def connect():
            connection=duckdb.connect(str(database),config={'threads':2})
            connection.execute("SET TimeZone='UTC'")
            return connection
        report['isolation']='DuckDB snapshot transaction per query pack, same-process connections'
    event='__w6_synthetic_event__';article='__w6_synthetic_article__'
    with connect() as connection:
        assert connection.execute('SELECT count(*) FROM events WHERE event_id=?',[event]).fetchone()[0]==0
        when,day,month=connection.execute('SELECT max(first_published_at),max(recorded_day),max(recorded_month) FROM events').fetchone()
        assert when is not None,'Choose a nonempty event fixture'
        def change(connection,generation):
            connection.execute('BEGIN')
            if generation%2:
                connection.execute('INSERT INTO events VALUES (?,?,NULL,NULL,?,NULL,NULL,NULL,NULL,?,?)',[event,when,'W6_SYNTHETIC_ONLY',day,month])
                connection.execute('INSERT INTO articles VALUES (?,?,?,?)',[article,'synthetic_fixture','Synthetic W6 concurrency probe',when])
                connection.execute('INSERT INTO event_articles VALUES (?,?)',[article,event])
            else:
                connection.execute('DELETE FROM event_articles WHERE article_key=?',[article])
                connection.execute('DELETE FROM articles WHERE article_key=?',[article])
                connection.execute('DELETE FROM events WHERE event_id=?',[event])
            connection.execute('UPDATE generation SET value=?',[generation])
            connection.execute('COMMIT')
        expected={0:results(connection)}
        change(connection,1);expected[1]=results(connection);change(connection,2)
    if backend=='postgresql':
        # Do not use PostgreSQL itself as the only query-result oracle.
        with duckdb.connect(str(database)) as control:
            control.execute("SET TimeZone='UTC'")
            assert results(control)==expected[0],'PostgreSQL initial queries differ from DuckDB control'
            change(control,1)
            assert results(control)==expected[1],'PostgreSQL updated queries differ from DuckDB control'
            change(control,2)
        report['independent_duckdb_query_control']=True
    atomic_json(work/'expected_query_results.json',expected)
    atomic_json(work/'query_pack.json',QUERIES)
    report['synthetic_write_fixture']='One declared synthetic event/article/link toggled atomically in the clone; casualties stay NULL; original Gold untouched.'
    stop=threading.Event();barrier=threading.Barrier(args.clients+1)
    latencies={name:[] for name in QUERIES};errors=[];commits=[];spans=[]
    def reader(index):
        try:
            with connect() as connection:
                barrier.wait(timeout=60)
                started=time.perf_counter()
                for round_number in range(args.rounds):
                    connection.execute('BEGIN')
                    generation=connection.execute('SELECT value FROM generation').fetchone()[0]
                    for query,sql in QUERIES.items():
                        before=time.perf_counter()
                        received=connection.execute(sql).fetchall()
                        elapsed=time.perf_counter()-before
                        actual=logical_result(received)
                        if actual!=expected[generation%2][query]:
                            raise AssertionError(f'query={query}, client={index}, round={round_number}, generation={generation}')
                        latencies[query].append(elapsed)
                    connection.execute('COMMIT')
                spans.append((started,time.perf_counter()))
        except BaseException as error:
            errors.append(repr(error));barrier.abort();stop.set()
    def writer():
        try:
            with connect() as connection:
                generation=2
                while not stop.is_set():
                    generation+=1;change(connection,generation)
                    commits.append((generation,time.perf_counter()))
                    stop.wait(.01)
        except BaseException as error:
            errors.append('writer: '+repr(error));stop.set()
    readers=[threading.Thread(target=reader,args=(index,)) for index in range(args.clients)]
    background=None
    try:
        for thread in readers:thread.start()
        barrier.wait(timeout=60)
        if args.writes:
            background=threading.Thread(target=writer);background.start()
        for thread in readers:thread.join()
        stop.set()
        if background:background.join()
        assert not errors,errors
        assert all(len(values)==args.clients*args.rounds for values in latencies.values())
        first,last=min(span[0] for span in spans),max(span[1] for span in spans)
        overlap=[generation for generation,stamp in commits if first<=stamp<=last]
        assert not args.writes or overlap,'No write committed during the reader interval'
        report['duration_seconds']=last-first
        report['writes_during_reads']=len(overlap)
        report['query_metrics']={}
        for query,values in latencies.items():
            ordered=sorted(values)
            report['query_metrics'][query]={'samples':len(values),'p50_s':ordered[int((len(ordered)-1)*.5)],
                                           'p95_s':ordered[int((len(ordered)-1)*.95)],'p99_s':ordered[int((len(ordered)-1)*.99)],
                                           'first_observed_s':values[0]}
        report['status']='passed'
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        stop.set()
        for thread in readers:
            if thread.is_alive():thread.join(timeout=10)
        if background and background.is_alive():background.join(timeout=10)
        report['source_database_unchanged']=digest(source_db)==source_hash
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_hash
        if not all(report[key] for key in ('source_database_unchanged','business_source_unchanged','production_pointer_unchanged')):report['status']='invalid'
        atomic_json(work/'query_latencies.json',latencies)
        report['query_latencies_sha256']=digest(work/'query_latencies.json')
        atomic_json(work/'query_validation.json',report)
        export_evidence(work,experiment/'query_checks'/name)
        print(json.dumps({'id':name,'status':report['status'],'clients':args.clients,'writes':args.writes}),flush=True)
        if report['status']=='invalid':
            raise RuntimeError('Query trial invalidated by a changed source database or business code; inspect query_validation.json')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('trial')
    parser.add_argument('--clients',type=int,choices=[1,5,10],default=1)
    parser.add_argument('--rounds',type=int,default=50);parser.add_argument('--writes',action='store_true')
    parser.add_argument('--backend',choices=['duckdb','postgresql'],default='duckdb')
    parser.add_argument('--repetition',type=int,default=0)
    args=parser.parse_args()
    if args.rounds<1:parser.error('rounds must be positive')
    run(args)
