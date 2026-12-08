"""Real isolated Kafka -> production Python business logic -> private Gold.

W0 diagnostic on the host is not a ranked Linux-volume architecture benchmark.
Every output stays under its experiment; no production publication is called.
"""
import argparse
from contextlib import contextmanager
from datetime import datetime,timezone
import json,os,platform,shutil,statistics,subprocess,sys,threading,time,traceback
from pathlib import Path
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import duckdb
import polars as pl
import psutil
from kafka import KafkaConsumer,KafkaProducer,TopicPartition
from kafka.admin import KafkaAdminClient,NewTopic
from a2.config import atomic_json
from experiment import current,digest,core_fingerprint


class Resources:
    def __init__(self):self.stop=threading.Event();self.rows=[];self.thread=threading.Thread(target=self.sample,daemon=True)
    def sample(self):
        process=psutil.Process();process.cpu_percent()
        while not self.stop.is_set():
            memory=psutil.virtual_memory()
            row=dict(at=time.time(),rss_bytes=process.memory_info().rss,cpu_pct=process.cpu_percent(),host_available_bytes=memory.available,swap_used=psutil.swap_memory().used)
            for name in ('memory.current','memory.peak','memory.max'):
                path=Path('/sys/fs/cgroup')/name
                if path.exists():
                    value=path.read_text().strip();row['cgroup_'+name.replace('.','_')]=int(value) if value.isdigit() else value
            self.rows.append(row)
            self.stop.wait(.5)
    def __enter__(self):self.thread.start();return self
    def __exit__(self,*_):self.stop.set();self.thread.join(timeout=2)


def canonical_groups(path,prefix):
    with duckdb.connect(str(path),read_only=True) as connection:
        return connection.execute(f'SELECT event_id,article_key FROM {prefix}event_articles ORDER BY event_id,article_key').fetchall()


def validate_outputs(catalog,raw_keys,batch_path,stream_path):
    assert catalog.height==len(raw_keys)==catalog['article_key'].n_unique()
    assert set(catalog['article_key'])==set(raw_keys)
    confirmed=set(catalog.filter((pl.col('accident_label')=='accident')&~pl.col('is_duplicate'))['article_key'])
    checks={}
    for mode,path,prefix in [('batch',batch_path,'canonical_'),('stream',stream_path,'provisional_')]:
        with duckdb.connect(str(path),read_only=True) as c:
            actual={r[0] for r in c.execute(f'SELECT article_key FROM {prefix}articles').fetchall()}
            assert actual==confirmed,(mode,'confirmed article keys differ')
            links=c.execute(f'SELECT count(*),count(DISTINCT article_key) FROM {prefix}event_articles').fetchone()
            pending=c.execute(f"SELECT count(*) FROM {prefix}match_reviews WHERE status='pending'").fetchone()[0]
            pending_keys=[r[0] for r in c.execute(f"SELECT article_key FROM {prefix}match_reviews WHERE status='pending'").fetchall()]
            linked_keys={r[0] for r in c.execute(f'SELECT article_key FROM {prefix}event_articles').fetchall()}
            events=c.execute(f'SELECT count(*) FROM {prefix}events').fetchone()[0]
            assert links[0]==links[1] and links[0]+pending==len(confirmed)
            assert len(pending_keys)==len(set(pending_keys))
            assert not linked_keys.intersection(pending_keys)
            assert linked_keys.union(pending_keys)==confirmed
            checks[mode]=dict(articles=len(actual),events=events,linked=links[0],pending=pending)
    return dict(input_rows=catalog.height,keys_preserved=True,unique_assignments=True,counts=checks)


def run(args):
    directory=current(args.experiment)
    frozen=json.loads((directory/'checkpoints.json').read_text(encoding='utf-8'))
    if core_fingerprint()!=frozen['core_sha256']:raise ValueError('Production business source changed since freeze; create a new frozen experiment')
    from auxiliary import activate_frozen
    annotations=activate_frozen(directory)
    dataset=directory/'datasets'/args.dataset
    meta=json.loads((dataset/'manifest.json').read_text(encoding='utf-8'))
    if digest(dataset/'raw.parquet')!=meta['raw_sha256']:raise ValueError('Dataset changed')
    raw=pl.read_parquet(dataset/'raw.parquet');reference=pl.read_parquet(dataset/'reference.parquet')
    trial_id='P0-A2-business-full-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    artifact_trial=directory/'runs'/trial_id;artifact_trial.mkdir(parents=True)
    trial=Path(args.work_root)/directory.name/trial_id if args.work_root else artifact_trial
    trial.mkdir(parents=True,exist_ok=True)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_hash=digest(pointer)
    timeline={};result=dict(trial_id=trial_id,candidate='A2-production-State-Polars-DuckDB',profile='business-full',workload=meta['id'],
        ranking_eligible=False,execution=('container diagnostic smoke on Linux volume' if args.work_root else 'host-native diagnostic smoke'),
        core_sha256=frozen['core_sha256'],dataset_sha256=meta['raw_sha256'],bootstrap=args.bootstrap,
        network_enrichment=False,matching='production embeddings enabled; batch 48h and stream past-only 24h',
        started_at=datetime.now(timezone.utc).isoformat(),status='running')
    result['producer_settings']=dict(acks='all',retries=10,max_in_flight_requests_per_connection=1,max_request_size=8388608)
    result['io_profile']='docker-linux-volume' if args.work_root else 'host-filesystem'
    result['working_directory']=str(trial)
    result['manual_review_overrides']=True
    result['auxiliary_manifest_sha256']=digest(directory/'auxiliary_manifest.json')
    result['runtime']=dict(python=sys.version,platform=platform.platform(),hostname=platform.node())
    harness=trial/'harness_source';harness.mkdir()
    for file in Path(__file__).parent.glob('*.py'):shutil.copy2(file,harness/file.name)
    result['harness_sha256']={p.name:digest(p) for p in harness.glob('*.py')}
    atomic_json(trial/'config.json',result)
    def progress(phase,**extra):
        value=dict(trial_id=trial_id,pid=os.getpid(),phase=phase,at=datetime.now(timezone.utc).isoformat(),**extra)
        atomic_json(directory/'live_status.json',value);print(json.dumps(value,default=str),flush=True)
    @contextmanager
    def phase(name):
        progress(name);begin=time.perf_counter()
        try:yield
        finally:timeline[name]=time.perf_counter()-begin;atomic_json(trial/'timings.json',timeline)
    topic='role-'+trial_id.lower();group=topic+'-consumer'
    admin=KafkaAdminClient(bootstrap_servers=args.bootstrap,api_version_auto_timeout_ms=15000)
    try:admin.create_topics([NewTopic(topic,1,1)])
    finally:admin.close()
    client=KafkaProducer(bootstrap_servers=args.bootstrap,acks='all',retries=10,max_request_size=8388608,
                        max_in_flight_requests_per_connection=1,
                        value_serializer=lambda v:json.dumps(v,ensure_ascii=False,default=str).encode('utf-8'))
    consumer=KafkaConsumer(bootstrap_servers=args.bootstrap,group_id=group,enable_auto_commit=False,
                           max_poll_records=512,max_partition_fetch_bytes=8388608,max_poll_interval_ms=3600000)
    partition=TopicPartition(topic,0);consumer.assign([partition]);consumer.seek(partition,0)
    from a2.state import State
    state=State(trial/'journal.duckdb');state.db.execute("SET memory_limit='256MB'")
    sent_at=[];acknowledged=[];producer_error=[];producer_done=threading.Event()
    samples=Resources()
    def produce():
        futures=[]
        try:
            for index,row in enumerate(raw.iter_rows(named=True)):
                if args.rate:
                    deadline=clock_start+index/args.rate
                    if deadline>time.perf_counter():time.sleep(deadline-time.perf_counter())
                sent_at.append(time.perf_counter())
                envelope=dict(article=row,bronze_reference='frozen-catalog-raw-fields/'+meta['id'],
                              bronze_sha256=meta['raw_sha256'],input_kind='catalog_raw_replay',schema_version=1)
                futures.append(client.send(topic,value=envelope))
                if len(futures)>=128:
                    for future in futures:
                        ack=future.get(timeout=120);acknowledged.append(dict(topic=ack.topic,partition=ack.partition,offset=ack.offset))
                    futures=[]
            for future in futures:
                ack=future.get(timeout=120);acknowledged.append(dict(topic=ack.topic,partition=ack.partition,offset=ack.offset))
            client.flush(timeout=120)
            atomic_json(trial/'producer_acks.json',acknowledged)
            if len(acknowledged)!=raw.height or len({(v['topic'],v['partition'],v['offset']) for v in acknowledged})!=raw.height:
                raise ValueError('Producer ACK accounting did not preserve unique offsets')
        except BaseException as error:producer_error.append(repr(error))
        finally:producer_done.set()
    try:
        with samples:
            clock_start=time.perf_counter();thread=threading.Thread(target=produce,daemon=True);thread.start()
            with phase('kafka_ingest_and_normalize'):
                received=0;last=time.monotonic()
                while received<raw.height:
                    if producer_error:raise RuntimeError(producer_error[0])
                    records=[r for batch in consumer.poll(timeout_ms=1000).values() for r in batch]
                    if not records:
                        if producer_done.is_set() and time.monotonic()-last>30:raise TimeoutError('Consumer failed to catch produced rows')
                        continue
                    stats=state.ingest(records);received+=len(records);last=time.monotonic()
                    progress('kafka_ingest_and_normalize',received=received,target=raw.height,batch=stats)
                thread.join(timeout=120)
                if not producer_done.is_set() or producer_error:raise RuntimeError('Producer incomplete')
                assert state.counts()['quarantined']==0,state.counts()
                frame=state.frame()
                assert set(frame['article_key'])==set(reference['article_key'])
            from a2.processing import prepare
            with phase('dedup_filter_extract'):
                catalog,paths=prepare(frame,trial/'silver',annotations=annotations,enrich=False)
            from a2.projection import canonical_projection,stream_projection
            from config import MatchConfig
            config=MatchConfig(semantic_cache_dir=str(ROOT/'data/models/fastembed'))
            with phase('batch_embeddings_and_matching'):
                batch=canonical_projection(paths,trial/'canonical.duckdb',config)
            with phase('stream_embeddings_and_matching'):
                stream=stream_projection(paths,catalog,trial/'provisional.duckdb',MatchConfig(radius_hours=24,semantic_cache_dir=config.semantic_cache_dir))
            query_ready=time.perf_counter()
            with phase('validate_private_generation'):
                correctness=validate_outputs(catalog,reference['article_key'].to_list(),trial/'canonical.duckdb',trial/'provisional.duckdb')
                state_counts=state.counts();offset=consumer.position(partition)
                assert offset==raw.height
                # Isolated serving manifest only. Deliberately no call to a2.publish.
                manifest=dict(architecture='A2-isolated-business-smoke',catalog=str(trial/'silver/catalog.parquet'),
                              batch=batch,stream=stream,correctness=correctness,kafka=state_counts)
                atomic_json(trial/'private_manifest.json',manifest)
            published=time.perf_counter()
            consumer.commit()
            assert consumer.committed(partition)==offset
            with phase('replay_idempotency'):
                revision=state.meta('revision');consumer.seek(partition,0);again=0;replay_started=time.monotonic()
                while again<raw.height:
                    if time.monotonic()-replay_started>120:raise TimeoutError('Replay did not reach frozen watermark')
                    records=[r for batch in consumer.poll(timeout_ms=1000).values() for r in batch]
                    if not records:continue
                    stats=state.ingest(records);again+=len(records)
                    assert stats['inserted']==stats['updated']==stats['quarantined']==0
                assert state.meta('revision')==revision
                assert state.counts()['articles']==raw.height
            label_diffs=catalog.select('article_key','accident_label').join(reference.select('article_key',pl.col('accident_label').alias('saved_label')),on='article_key').filter(pl.col('accident_label')!=pl.col('saved_label'))
            label_diffs.write_parquet(trial/'saved_catalog_label_differences.parquet')
            result.update(status='passed',correctness=correctness,kafka=dict(topic=topic,group=group,committed=offset,target=raw.height,counts=state_counts,replay_unchanged=True),
                          timings_seconds=timeline,input_rows=raw.height,saved_catalog_label_differences=label_diffs.height,
                          diagnostic_note='Saved full-history labels may differ because subset dedup context and frozen review overrides are applied afresh; differences are reported, not an NLP accuracy certificate.',
                          throughput_to_private_publication=raw.height/(published-clock_start),
                          latency_to_query_ready_p95_seconds=sorted(query_ready-t for t in sent_at)[int((len(sent_at)-1)*.95)],
                          latency_to_private_publication_p95_seconds=sorted(published-t for t in sent_at)[int((len(sent_at)-1)*.95)],
                          model_startup_note='Model construction/embedding occurs inside matching timers; first smoke includes cold model initialization, no steady-state ranking claim.')
    except BaseException as error:
        result.update(status='failed',error=repr(error),traceback=traceback.format_exc(),timings_seconds=timeline)
        raise
    finally:
        client.close(timeout=10);consumer.close();state.close()
        result['production_pointer_unchanged']=digest(pointer)==pointer_hash
        result['business_source_unchanged']=core_fingerprint()==frozen['core_sha256']
        if not result['production_pointer_unchanged'] or not result['business_source_unchanged']:
            result['status']='invalid';result['error']='Production pointer or business code changed during trial; do not rank'
        result['producer_accounting']=dict(attempted=len(sent_at),acknowledged=len(acknowledged),error=producer_error)
        result['resources']=dict(samples=len(samples.rows),worker_rss_peak_bytes=max((r['rss_bytes'] for r in samples.rows),default=None),
                                host_free_min_bytes=min((r['host_available_bytes'] for r in samples.rows),default=None),
                                cpu_pct_mean=statistics.mean(r['cpu_pct'] for r in samples.rows) if samples.rows else None)
        result['resources']['cgroup_memory_current_sampled_peak']=max((r.get('cgroup_memory_current',0) for r in samples.rows),default=0)
        result['resources']['cpu_scope']='main Python process; use container/group counters for cross-engine CPU ranking'
        atomic_json(trial/'resources.json',samples.rows)
        atomic_json(trial/'result.json',result)
        atomic_json(trial/'dependencies_after.txt.json',{'pip_freeze':subprocess.run([sys.executable,'-m','pip','freeze'],capture_output=True,text=True).stdout})
        if trial!=artifact_trial:
            export_started=time.perf_counter()
            shutil.copytree(trial,artifact_trial,dirs_exist_ok=True)
            result['diagnostic_artifact_export_seconds']=time.perf_counter()-export_started
            atomic_json(artifact_trial/'result.json',result)
        checkpoints=json.loads((directory/'checkpoints.json').read_text(encoding='utf-8'))
        checkpoints.setdefault('trials',{})[trial_id]=dict(status=result['status'],path=f'runs/{trial_id}/result.json')
        checkpoints['phase']='business_smoke_passed' if result['status']=='passed' else 'business_smoke_failed'
        atomic_json(directory/'checkpoints.json',checkpoints)
        progress(checkpoints['phase'],result=str(trial/'result.json'),summary=result.get('correctness'),error=result.get('error'))


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment');parser.add_argument('--dataset',default='W0-500-s20261201-dated-v1')
    parser.add_argument('--bootstrap',default='127.0.0.1:39092');parser.add_argument('--rate',type=float,default=0)
    parser.add_argument('--work-root',type=Path,help='Use a private Linux volume for journal/Silver/Gold; export evidence after measuring')
    run(parser.parse_args())
