"""Calibrate the actual A2 Runtime with private status/publication and live input."""
import argparse,json,os,platform,shutil,sys,threading,time,traceback
from importlib.metadata import version as package_version
from pathlib import Path
from datetime import datetime,timezone
from uuid import uuid4
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import polars as pl
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient,NewTopic
from a2.config import atomic_json
from experiment import current,digest,core_fingerprint,freeze_harness
from auxiliary import activate_frozen
from baseline import Resources,validate_outputs


def run(args):
    experiment=current(args.experiment)
    checkpoint=json.loads((experiment/'checkpoints.json').read_text(encoding='utf-8'))
    assert core_fingerprint()==checkpoint['core_sha256'],'Business code changed'
    activate_frozen(experiment)
    dataset=experiment/'datasets'/args.dataset
    info=json.loads((dataset/'manifest.json').read_text(encoding='utf-8'))
    assert digest(dataset/'raw.parquet')==info['raw_sha256']
    raw=pl.read_parquet(dataset/'raw.parquet');reference=pl.read_parquet(dataset/'reference.parquet')
    trial_id='P0-A2-live-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    artifact=experiment/'runs'/trial_id;artifact.mkdir(parents=True)
    trial=Path(args.work_root)/experiment.name/trial_id;trial.mkdir(parents=True)
    original=ROOT/'data_artifacts/dashboard_current.json';original_hash=digest(original)
    topic='role-'+trial_id.lower();group=topic+'-consumer'
    # Set bootstrap before Runtime module loads the constant.
    import a2.runtime as runtime_module
    import a2.publish as publisher_module
    import a2.producer as producer_module
    runtime_module.BOOTSTRAP=args.bootstrap
    producer_module.BOOTSTRAP=args.bootstrap
    runtime_module.HOME=trial/'runtime';runtime_module.HOME.mkdir()
    runtime_module.STATUS=runtime_module.HOME/'live_status.json'
    runtime_module.STOP=runtime_module.HOME/'stop.request'
    publisher_module.DATA_ARTIFACTS_DIR=trial/'ui'
    timings={};ready={};published=[]
    def timed(name,original_function):
        def wrapper(*values,**kwargs):
            started=time.perf_counter()
            try:return original_function(*values,**kwargs)
            finally:timings.setdefault(name,[]).append(time.perf_counter()-started)
        return wrapper
    runtime_module.prepare=timed('prepare',runtime_module.prepare)
    runtime_module.stream_projection=timed('stream_projection',runtime_module.stream_projection)
    runtime_module.canonical_projection=timed('canonical_projection',runtime_module.canonical_projection)
    original_publish=runtime_module.publish
    def private_publish(settings,catalog,*values):
        started=time.perf_counter();manifest=original_publish(settings,catalog,*values)
        now=time.perf_counter()
        for key in catalog['article_key']:ready.setdefault(key,now)
        published.append(dict(path=manifest['path'],rows=catalog.height,revision=manifest['revision'],batch_revision=manifest['batch_revision'],at=now))
        timings.setdefault('private_publish',[]).append(now-started)
        return manifest
    runtime_module.publish=private_publish
    settings=dict(run_id=trial_id,topic=topic,group=group,state=str(trial/'journal.duckdb'),silver=str(trial/'silver'),
                  stream=str(trial/'provisional.duckdb'),canonical=str(trial/'canonical.duckdb'),outbox=str(trial/'unused_outbox.json'))
    sent={};producer_error=[];done=threading.Event();resources=Resources()
    result=dict(trial_id=trial_id,candidate='A2-actual-Runtime',profile='business-full-live',workload=info['id'],
                rate=args.rate,status='running',ranking_eligible=False,io='docker-linux-volume',
                core_sha256=checkpoint['core_sha256'],manual_review_overrides=True,
                note='Historical replay and first classified publication in private serving generations; no role winner inferred from one trial.')
    result['driver_file']='processor_live_trial.py'
    result['driver_lineage']={'parent':'live_trial.py','parent_sha256':'242ef9cdfaa8bb6534f1facf63a62b994566f1f9c43380b37270f1515391ee04','change':'SDK registry/CLI and explicit wall window; same release/visibility/publication/timer body'}
    result['runtime']={'python':sys.version,'platform':platform.platform(),'container_hostname':platform.node(),
                       'packages':{name:package_version(name) for name in
                                   ('polars','duckdb','fastembed','kafka-python','pyspark')},
                       'cgroup_limits':{name:(Path('/sys/fs/cgroup')/name).read_text().strip()
                                        for name in ('cpu.max','memory.max') if (Path('/sys/fs/cgroup')/name).exists()}}
    result['harness_sha256']=freeze_harness(trial)
    result['dataset_sha256']=info['raw_sha256']
    result['auxiliary_manifest_sha256']=digest(experiment/'auxiliary_manifest.json')
    result['purpose']=args.purpose
    result['repetition']=args.repetition
    result['cache_profile']=args.cache_profile
    result['publication_read_clients']=args.read_clients
    result['processor']=args.processor
    if args.processor!='polars':result['candidate']=args.processor+'-actual-Runtime'
    processor_source=Path(__file__).parent/'processors'
    shutil.copytree(processor_source,trial/'harness_source/processors',ignore=shutil.ignore_patterns('__pycache__'))
    result['processor_source_sha256']={path.name:digest(path) for path in processor_source.glob('*.py')}
    if args.purpose in ('main-baseline','main-comparison'):
        protocol=experiment/'comparison_protocol_v1.json'
        if not protocol.exists():raise ValueError('Freeze comparison protocol before main trials')
        result['comparison_protocol_sha256']=digest(protocol)
    atomic_json(trial/'config.json',result)
    measuring=threading.Event()
    from events.similarity import TextModel as BusinessTextModel
    original_model_init=BusinessTextModel.__init__
    def measured_model_init(self,*values,**kwargs):
        started=time.perf_counter()
        try:original_model_init(self,*values,**kwargs)
        finally:
            if measuring.is_set():timings.setdefault('text_model_initialization_including_tfidf_and_embeddings',[]).append(time.perf_counter()-started)
    BusinessTextModel.__init__=measured_model_init
    runtime=None;producer=None;readers=None;adapter=None
    from bulk_trial import cpu_usage
    wall_started=time.time()
    setup_started=time.perf_counter();setup_cpu=cpu_usage()
    try:
        from processors.sdk_registry import create
        adapter,scope=create(args.processor)
        result['processor_scope']=scope
        if adapter:
            runtime_module.prepare=timed('prepare',adapter.prepare)
            result['processor_startup_seconds']=adapter.startup_seconds
            if hasattr(adapter,'jar_sha256'):result['engine_jar_sha256']=adapter.jar_sha256
        runtime=runtime_module.Runtime(settings,batch_seconds=900,enrich=False)
        runtime.state.db.execute("SET memory_limit='512MB'")
        runtime.state.ingest=timed('journal_ingest_and_normalize',runtime.state.ingest)
        runtime.state.frame=timed('journal_materialize_frame',runtime.state.frame)
        if args.cache_profile=='warm':
            from events.similarity import TextModel
            from config import MatchConfig
            warm_started=time.perf_counter()
            TextModel(['__engine_warmup_not_an_input_article__'],semantic_model=MatchConfig().semantic_model,cache_dir=str(ROOT/'data/models/fastembed'))
            result['model_warmup_seconds']=time.perf_counter()-warm_started
        producer=KafkaProducer(bootstrap_servers=args.bootstrap,acks='all',retries=10,max_in_flight_requests_per_connection=1,max_request_size=8388608,
                              value_serializer=lambda value:json.dumps(value,ensure_ascii=False,default=str).encode('utf-8'))
        if args.read_clients:
            from publication_readers import PublicationReaders
            readers=PublicationReaders(trial/'ui',args.read_clients)
            readers.start()
        def produce():
            futures=[]
            try:
                for index,(row,key) in enumerate(zip(raw.iter_rows(named=True),reference['article_key'])):
                    deadline=start+index/args.rate
                    if deadline>time.perf_counter():time.sleep(deadline-time.perf_counter())
                    sent[key]=time.perf_counter()
                    futures.append(producer.send(topic,value=dict(article=row,bronze_reference='frozen-catalog-raw-fields/'+info['id'],bronze_sha256=info['raw_sha256'],input_kind='catalog_raw_replay',schema_version=1)))
                for future in futures:future.get(timeout=120)
                producer.flush(timeout=120)
            except BaseException as error:producer_error.append(repr(error))
            finally:done.set()
        with resources:
            measured_cpu=cpu_usage()
            start=time.perf_counter();measuring.set();thread=threading.Thread(target=produce,daemon=True);thread.start()
            while not done.is_set() or runtime.state.counts()['messages']<raw.height:
                if producer_error:raise RuntimeError(producer_error[0])
                if readers and readers.errors:raise AssertionError(readers.errors)
                if time.perf_counter()-start>3600:raise TimeoutError('Live calibration exceeded one hour')
                runtime.live_tick()
                status=dict(pid=os.getpid(),trial_id=trial_id,phase='live_calibration',received=runtime.state.counts()['messages'],target=raw.height,publications=len(published))
                atomic_json(experiment/'live_status.json',status);print(json.dumps(status),flush=True)
            runtime.materialize(True)
            offset=runtime.consumer.position(runtime.tp);runtime.consumer.commit()
            assert runtime.consumer.committed(runtime.tp)==offset==raw.height
            catalog=pl.read_parquet(trial/'silver/catalog.parquet')
            correctness=validate_outputs(catalog,reference['article_key'].to_list(),trial/'canonical.duckdb',trial/'provisional.duckdb')
            if readers:result['publication_read_validation']=readers.finish()
            assert set(ready)==set(sent)
            latencies=sorted(ready[key]-stamp for key,stamp in sent.items())
            result.update(status='passed',correctness=correctness,kafka_committed=offset,input_rows=raw.height,
                          duration_s=time.perf_counter()-start,publication_count=len(published),
                          live_latency_p50_s=latencies[int((len(latencies)-1)*.5)],live_latency_p95_s=latencies[int((len(latencies)-1)*.95)],
                          timings_seconds=timings)
            finished_cpu=cpu_usage()
            result['primary_wall_window']={'started_unix':wall_started,'finished_unix':time.time(),
                'scope':'Setup through live/final publication and final accounting; excludes export/post-validation. Wall markers only bracket external service samples; durations use monotonic clock.'}
            result['container_cpu_seconds']=finished_cpu-measured_cpu if measured_cpu is not None else None
            result['container_cpu_seconds_including_setup']=finished_cpu-setup_cpu if setup_cpu is not None else None
            result['end_to_end_including_engine_setup_s']=time.perf_counter()-setup_started
            if adapter:
                result['processor_calls']=adapter.calls
                for attribute in ('stream_progress','engine_jobs'):
                    if hasattr(adapter,attribute):result[attribute]=getattr(adapter,attribute)
            atomic_json(trial/'message_visibility.json',[dict(article_key=key,sent=sent[key],ready=ready[key],latency=ready[key]-sent[key]) for key in sent])
            atomic_json(trial/'publications.json',published)
    except BaseException as error:
        result.update(status='failed',error=repr(error),traceback=traceback.format_exc());raise
    finally:
        measuring.clear()
        if readers:
            readers.stop.set()
            for reader in readers.threads:reader.join(timeout=30)
            atomic_json(trial/'publication_reads.json',{'rows':readers.rows,'errors':readers.errors})
        cleanup_errors=[]
        for name,instance,options in [('producer',producer,{'timeout':10}),('runtime',runtime,{}),('processor',adapter,{})]:
            if instance:
                try:instance.close(**options)
                except BaseException as error:cleanup_errors.append({'component':name,'error':repr(error)})
        if cleanup_errors:
            result.update(status='failed',cleanup_errors=cleanup_errors)
        result['finished_at']=datetime.now(timezone.utc).isoformat()
        result['production_pointer_unchanged']=digest(original)==original_hash
        result['business_source_unchanged']=core_fingerprint()==checkpoint['core_sha256']
        if not result['production_pointer_unchanged'] or not result['business_source_unchanged']:result['status']='invalid'
        atomic_json(trial/'resources.json',resources.rows)
        atomic_json(trial/'result.json',result)
        from artifact_io import export_evidence
        export_evidence(trial,artifact)
        latest=json.loads((experiment/'checkpoints.json').read_text(encoding='utf-8'))
        latest['trials'][trial_id]=dict(status=result['status'],path=f'runs/{trial_id}/result.json')
        latest['phase']='live_calibration_'+result['status'];atomic_json(experiment/'checkpoints.json',latest)
        print(json.dumps(result,default=str),flush=True)
        if result['status']=='invalid':
            raise RuntimeError('Live trial invalidated by changed production pointer or business code; inspect result.json')
        if cleanup_errors:
            raise RuntimeError('Live trial cleanup failed; failed result preserved')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--dataset',default='W0-500-s20261201-dated-v1')
    parser.add_argument('--work-root',default='/work');parser.add_argument('--bootstrap',default='kafka:9092')
    parser.add_argument('--rate',type=float,default=5)
    parser.add_argument('--purpose',choices=['calibration','main-baseline','main-comparison'],default='calibration')
    parser.add_argument('--repetition',type=int,default=0)
    parser.add_argument('--cache-profile',choices=['cold','warm'],default='cold')
    parser.add_argument('--read-clients',type=int,choices=[0,1,5,10],default=0)
    parser.add_argument('--processor',choices=['polars','spark','structured','flink','storm','kafkastreams'],default='polars')
    args=parser.parse_args()
    if args.rate<=0:parser.error('--rate must be positive')
    run(args)
