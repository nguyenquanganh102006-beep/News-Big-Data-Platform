"""Actual A2 Runtime backfill, one closed watermark, private publications.

Unlike W1 this measures a finite historical rebuild: enqueue the frozen input,
drain through production normalization/Silver and both matching projections,
then publish. Enqueue, processing and export are reported separately.
"""
import argparse
from datetime import datetime, timezone
import json
from importlib.metadata import version as package_version
from pathlib import Path
import platform
import shutil
import sys
import time
import traceback
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/'src'), str(Path(__file__).parent)]
import polars as pl
from kafka import KafkaProducer
from a2.config import atomic_json
from auxiliary import activate_frozen
from baseline import Resources, validate_outputs
from experiment import current, core_fingerprint, digest, freeze_harness


def cpu_usage():
    path = Path('/sys/fs/cgroup/cpu.stat')
    if not path.exists():
        return None
    fields = dict(line.split() for line in path.read_text().splitlines())
    return int(fields['usage_usec']) / 1000000


def run(args):
    experiment = current(args.experiment)
    checkpoint = json.loads((experiment/'checkpoints.json').read_text(encoding='utf-8'))
    assert checkpoint['core_sha256'] == core_fingerprint(), 'Frozen source changed'
    activate_frozen(experiment)
    dataset = experiment/'datasets'/args.dataset
    metadata = json.loads((dataset/'manifest.json').read_text(encoding='utf-8'))
    assert digest(dataset/'raw.parquet') == metadata['raw_sha256']
    layout_metrics = None
    if getattr(args, 'layout_trial', None):
        from layout_replay import load
        raw, layout_metrics = load(experiment, metadata, checkpoint['core_sha256'], args)
    else:
        raw = pl.read_parquet(dataset/'raw.parquet')
    input_validation = dataset/'input_validation.json'
    if input_validation.exists():
        validation = json.loads(input_validation.read_text(encoding='utf-8'))
        assert not validation['identity_mismatches']
        keys = validation['valid_keys']
        expected_quarantine = len(validation['invalid_records'])
    else:
        keys = pl.read_parquet(dataset/'reference.parquet', columns=['article_key'])['article_key'].to_list()
        expected_quarantine = 0
    prefix = 'P2-replay-' if layout_metrics else 'P1-bulk-'
    trial_id = prefix+args.processor+'-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    trial = Path(args.work_root)/experiment.name/trial_id
    trial.mkdir(parents=True)
    artifact = experiment/'runs'/trial_id
    artifact.mkdir(parents=True)
    original = ROOT/'data_artifacts/dashboard_current.json'
    original_hash = digest(original)
    import a2.runtime as runtime_module
    import a2.producer as producer_module
    import a2.publish as publisher_module
    runtime_module.BOOTSTRAP = producer_module.BOOTSTRAP = args.bootstrap
    runtime_module.HOME = trial/'runtime'
    runtime_module.HOME.mkdir()
    runtime_module.STATUS = runtime_module.HOME/'live_status.json'
    runtime_module.STOP = runtime_module.HOME/'stop.request'
    publisher_module.DATA_ARTIFACTS_DIR = trial/'ui'
    adapter = None
    timings = {}
    def timed(name, function):
        def call(*values, **keywords):
            started = time.perf_counter()
            try:
                return function(*values, **keywords)
            finally:
                timings.setdefault(name, []).append(time.perf_counter()-started)
        return call
    result = {'trial_id': trial_id, 'status': 'running', 'candidate': args.processor,
              'profile': 'actual-Runtime-closed-watermark', 'workload': args.dataset,
              'input_kind': metadata.get('input_kind', 'catalog_raw_replay'),
              'network_enrichment': False,
              'core_sha256': checkpoint['core_sha256'], 'dataset_sha256': metadata['raw_sha256'],
              'auxiliary_manifest_sha256': digest(experiment/'auxiliary_manifest.json'),
              'manual_review_overrides': True, 'cache_profile': args.cache_profile,
              'purpose': 'functional' if args.repetition == 0 else 'main-backfill',
              'repetition': args.repetition, 'ranking_eligible': False,
              'input_rows': raw.height, 'expected_quarantine': expected_quarantine,
              'harness_sha256': freeze_harness(trial)}
    result['driver_file']='processor_backfill_trial.py'
    if layout_metrics:
        result.update(profile='P2-raw-layout-replay', purpose='storage-replay',
                      layout=layout_metrics, storage_backend=layout_metrics['backend'])
    result['driver_lineage']={'parent':'bulk_trial.py','parent_sha256':'ed8d6cd0a606bda17eae89ec710353e2d04b34c7d556e3014fda4dd4f9790139','change':'Generic SDK selection/CLI, explicit wall window and failed-cleanup evidence; business/timer/publication/replay path retained'}
    result['runtime'] = {'python': sys.version, 'platform': platform.platform(),
                         'container_hostname': platform.node(),
                         'packages': {name: package_version(name) for name in
                                      ('polars', 'duckdb', 'fastembed', 'kafka-python', 'pyspark')},
                         'cgroup_limits': {name: (Path('/sys/fs/cgroup')/name).read_text().strip()
                                           for name in ('cpu.max', 'memory.max')
                                           if (Path('/sys/fs/cgroup')/name).exists()}}
    if args.repetition:
        protocol = experiment/'comparison_protocol_v1.json'
        assert protocol.exists(), 'Freeze comparison rules before main measurements'
        result['comparison_protocol_sha256'] = digest(protocol)
    processor_source = Path(__file__).parent/'processors'
    shutil.copytree(processor_source, trial/'harness_source/processors',
                    ignore=shutil.ignore_patterns('__pycache__'))
    result['processor_source_sha256'] = {path.name: digest(path) for path in processor_source.glob('*.py')}
    atomic_json(trial/'config.json', result)
    runtime = producer = None
    samples = Resources()
    try:
        required_space=max(8*1024**3,raw.height*65536)
        result['evidence_capacity']={'host_free_bytes':shutil.disk_usage(experiment).free,
                                     'linux_volume_free_bytes':shutil.disk_usage(trial).free,
                                     'required_host_free_bytes':required_space,
                                     'scope':'Operational evidence/scratch reserve checked before measurement; Linux virtual-volume free space is not independent physical host capacity'}
        if result['evidence_capacity']['host_free_bytes']<required_space:
            raise OSError('Insufficient physical host space for complete benchmark evidence; preserve prior trials and reclaim only verified benchmark copies before continuing')
        wall_started=time.time()
        setup_started = time.perf_counter()
        setup_cpu_started = cpu_usage()
        from processors.sdk_registry import create
        adapter,scope=create(args.processor)
        result['processor_scope']=scope
        if adapter:
            runtime_module.prepare=adapter.prepare
            result['processor_startup_seconds']=adapter.startup_seconds
            if hasattr(adapter,'jar_sha256'):result['engine_jar_sha256']=adapter.jar_sha256
        for name in ('prepare', 'stream_projection', 'canonical_projection', 'publish'):
            setattr(runtime_module, name, timed(name, getattr(runtime_module, name)))
        settings = dict(run_id=trial_id, topic='role-'+trial_id.lower(), group=trial_id.lower()+'-consumer',
                        state=str(trial/'journal.duckdb'), silver=str(trial/'silver'),
                        stream=str(trial/'provisional.duckdb'), canonical=str(trial/'canonical.duckdb'),
                        outbox=str(trial/'unused_outbox.json'))
        runtime = runtime_module.Runtime(settings, batch_seconds=900, enrich=False)
        runtime.state.db.execute("SET memory_limit='512MB'")
        runtime.state.ingest = timed('journal_ingest', runtime.state.ingest)
        if args.cache_profile == 'warm':
            from events.similarity import TextModel
            from config import MatchConfig
            started = time.perf_counter()
            TextModel(['__engine_warmup_not_an_input_article__'], semantic_model=MatchConfig().semantic_model,
                      cache_dir=str(ROOT/'data/models/fastembed'))
            result['model_warmup_seconds'] = time.perf_counter()-started
        producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks='all', retries=10,
                                 max_in_flight_requests_per_connection=1, max_request_size=8388608,
                                 value_serializer=lambda value: json.dumps(value, ensure_ascii=False, default=str).encode('utf-8'))
        with samples:
            cpu_start = cpu_usage()
            start = time.perf_counter()
            futures, offsets = [], []
            for row in raw.iter_rows(named=True):
                futures.append(producer.send(settings['topic'], value=dict(article=row,
                    bronze_reference='frozen-catalog-raw-fields/'+metadata['id'],
                    bronze_sha256=metadata['raw_sha256'], input_kind='catalog_raw_replay', schema_version=1)))
                if len(futures) == 128:
                    offsets.extend(future.get(timeout=120).offset for future in futures)
                    futures = []
            offsets.extend(future.get(timeout=120).offset for future in futures)
            producer.flush(timeout=120)
            assert offsets == list(range(raw.height)), 'Producer offset accounting differs'
            result['enqueue_seconds'] = time.perf_counter()-start
            outcome = runtime.drain(force_batch=True)
            finished = time.perf_counter()
            cpu_end = cpu_usage()
            result['primary_wall_window']={'started_unix':wall_started,'finished_unix':time.time(),
                'scope':'Setup/enqueue/drain/private publication; excludes replay/export/post-validation. Wall-clock markers only bracket external service samples; monotonic clock remains the duration source.'}
            result['duration_s'] = finished-start
            result['drain_and_publish_seconds'] = result['duration_s']-result['enqueue_seconds']
            result['end_to_end_including_engine_setup_s'] = finished-setup_started
            if layout_metrics:
                result['storage_and_pipeline_seconds'] = (
                    layout_metrics['filesystem_setup_seconds'] + layout_metrics['verified_read_seconds']
                    + result['end_to_end_including_engine_setup_s'])
                result['storage_timer_scope'] = ('Sum of filesystem setup, file checksum/read/order restoration '
                    'and pipeline setup through private publish. Excludes independent logical verification, '
                    'evidence packaging, replay check and post-validation.')
            result['container_cpu_seconds'] = cpu_end-cpu_start if cpu_start is not None else None
            result['container_cpu_seconds_including_setup'] = cpu_end-setup_cpu_started if setup_cpu_started is not None else None
            catalog = pl.read_parquet(trial/'silver/catalog.parquet')
            result['correctness'] = validate_outputs(catalog, keys, trial/'canonical.duckdb', trial/'provisional.duckdb')
            assert outcome['counts']['messages'] == raw.height
            assert outcome['counts']['quarantined'] == expected_quarantine
            assert outcome['kafka_committed'] == raw.height
            revision = runtime.state.meta('revision')
            runtime.consumer.seek(runtime.tp, 0)
            replay = runtime.drain(force_batch=True)
            assert runtime.state.meta('revision') == revision
            assert replay['consumed']['inserted'] == replay['consumed']['updated'] == 0
            assert replay['consumed']['replayed'] == raw.height
            result['replay_unchanged'] = True
            result['kafka_committed'] = outcome['kafka_committed']
            result['status'] = 'passed'
            if adapter:
                result['processor_calls'] = adapter.calls
                for attribute in ('stream_progress', 'engine_jobs'):
                    if hasattr(adapter, attribute):
                        result[attribute] = getattr(adapter, attribute)
    except BaseException as error:
        result.update(status='failed', error=repr(error), traceback=traceback.format_exc())
        raise
    finally:
        cleanup_errors=[]
        for component,instance,options in [('producer',producer,{'timeout':10}),('runtime',runtime,{}),('processor',adapter,{})]:
            if instance:
                try:instance.close(**options)
                except BaseException as error:cleanup_errors.append({'component':component,'error':repr(error)})
        if cleanup_errors:result.update(status='failed',cleanup_errors=cleanup_errors)
        result['timings_seconds'] = timings
        result['production_pointer_unchanged'] = digest(original) == original_hash
        result['business_source_unchanged'] = core_fingerprint() == checkpoint['core_sha256']
        if not result['production_pointer_unchanged'] or not result['business_source_unchanged']:
            result['status'] = 'invalid'
        result['finished_at'] = datetime.now(timezone.utc).isoformat()
        atomic_json(trial/'resources.json', samples.rows)
        atomic_json(trial/'result.json', result)
        from artifact_io import export_evidence
        export_evidence(trial, artifact)
        print(json.dumps(result, default=str), flush=True)
        if result['status'] == 'invalid':
            raise RuntimeError('Bulk trial invalidated by changed production pointer or business code; inspect result.json')
        if cleanup_errors:raise RuntimeError('Processor trial cleanup failed; failed evidence retained')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--dataset', required=True)
    parser.add_argument('--processor', choices=['polars', 'spark', 'structured', 'flink', 'hadoop', 'storm', 'kafkastreams'], default='polars')
    parser.add_argument('--cache-profile', choices=['cold', 'warm'], default='cold')
    parser.add_argument('--bootstrap', default='kafka:9092')
    parser.add_argument('--work-root', default='/work')
    parser.add_argument('--repetition', type=int, default=0)
    parser.add_argument('--layout-trial')
    parser.add_argument('--layout-sha256')
    run(parser.parse_args())
