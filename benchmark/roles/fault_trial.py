"""Hard process-exit/restart gates on the actual A2 commit path.

This exercises a killed Python owner with persisted journal/Kafka/snapshots;
it does not simulate power loss, filesystem fsync or broker-node failure.
Run sequentially outside other benchmark loads.
"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from auxiliary import activate_frozen
from experiment import current, core_fingerprint, digest


def processor_execution_proof(processor, recovered, marker=None):
    """A persisted Silver projection can legitimately need no transform on restart."""
    assert recovered['processor'] == processor
    before = []
    if marker is not None:
        assert marker['processor'] == processor
        before = marker.get('processor_calls', [])
    after = recovered.get('processor_calls', [])
    assert isinstance(before, list) and all(isinstance(call, dict) for call in before)
    assert isinstance(after, list) and all(isinstance(call, dict) for call in after)
    if processor != 'polars':
        assert before or after, 'No candidate processor call recorded before or after crash'
    return {'before_crash_calls': len(before), 'recovery_calls': len(after)}


def child(settings_path, point):
    config = json.loads(Path(settings_path).read_text())
    activate_frozen(Path(config['experiment']))
    import a2.runtime as runtime_module
    import a2.producer as producer_module
    import a2.publish as publisher_module
    home = Path(settings_path).parent
    runtime_module.HOME = home/'runtime'
    runtime_module.HOME.mkdir(exist_ok=True)
    runtime_module.STATUS = runtime_module.HOME/'live_status.json'
    runtime_module.STOP = runtime_module.HOME/'stop.request'
    runtime_module.BOOTSTRAP = producer_module.BOOTSTRAP = config['bootstrap']
    publisher_module.DATA_ARTIFACTS_DIR = home/'ui'
    from processors.sdk_registry import create
    adapter,scope=create(config.get('processor','polars'))
    if adapter:runtime_module.prepare=adapter.prepare
    runtime = runtime_module.Runtime(config['settings'], batch_seconds=900, enrich=False)
    runtime.state.db.execute("SET memory_limit='512MB'")
    def crash():
        atomic_json(home/'fault_marker.json', {'point': point, 'pid': os.getpid(),
                    'processor': config.get('processor', 'polars'),
                    'processor_calls': adapter.calls if adapter else [],
                    'counts': runtime.state.counts(), 'revision': runtime.state.meta('revision'),
                    'committed': runtime.consumer.committed(runtime.tp) or 0})
        # No finally, Python shutdown, or explicit DB/consumer close.
        os._exit(75)
    if point == 'after_journal':
        original = runtime.state.ingest
        def ingest(*args, **kwargs):
            original(*args, **kwargs)
            crash()
        runtime.state.ingest = ingest
    elif point == 'after_silver':
        original = runtime_module.prepare
        def prepare(*args, **kwargs):
            original(*args, **kwargs)
            crash()
        runtime_module.prepare = prepare
    elif point in ('before_publish', 'after_publish'):
        original = runtime_module.publish
        def publish(*args, **kwargs):
            if point == 'before_publish':
                crash()
            original(*args, **kwargs)
            crash()
        runtime_module.publish = publish
    try:
        outcome = runtime.drain(force_batch=True)
        proof={'outcome':outcome,'revision':runtime.state.meta('revision'),
               'processor':config.get('processor','polars'),'processor_scope':scope}
        if adapter:
            proof['processor_calls']=adapter.calls
            if hasattr(adapter,'jar_sha256'):proof['engine_jar_sha256']=adapter.jar_sha256
            for attribute in ('engine_jobs','stream_progress'):
                if hasattr(adapter,attribute):proof[attribute]=getattr(adapter,attribute)
        atomic_json(home/'recovery.json',proof)
    finally:
        try:runtime.close()
        finally:
            if adapter:adapter.close()


def run(args):
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    import polars as pl
    from baseline import validate_outputs
    from event_equivalence import compare_gold
    experiment = current(args.experiment)
    expected_source = json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint() == expected_source
    dataset = experiment/'datasets'/args.dataset
    metadata = json.loads((dataset/'manifest.json').read_text())
    assert digest(dataset/'raw.parquet') == metadata['raw_sha256']
    raw = pl.read_parquet(dataset/'raw.parquet')
    keys = pl.read_parquet(dataset/'reference.parquet', columns=['article_key'])['article_key'].to_list()
    # This is the valid-input crash fixture; invalid/late/update fixtures are
    # distinct W5 requirements and are not claimed by this runner.
    assert not metadata.get('expected_invalid_rows', 0)
    name = 'P0-faults-'+args.processor+'-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work = Path(args.work_root)/experiment.name/name
    work.mkdir(parents=True)
    pointer = ROOT/'data_artifacts/dashboard_current.json'
    pointer_hash = digest(pointer)
    report = {'id': name, 'status': 'running', 'workload': args.dataset,
              'dataset_sha256': metadata['raw_sha256'], 'core_sha256': expected_source,
              'processor':args.processor,
              'scope': 'Hard owner exit followed by supervisor cleanup of its process group, Kafka replay and final projection equivalence',
              'not_covered': ['power loss/fsync', 'broker failure', 'independent engine task/checkpoint failure', 'late data', 'URL updates', 'algorithm version repair'],
              'cases': {}}
    control = None
    try:
        for point in ('none', 'after_journal', 'after_silver', 'before_publish', 'after_publish'):
            home = work/point
            home.mkdir()
            topic = ('role-'+name+'-'+point).lower()
            admin = KafkaAdminClient(bootstrap_servers=args.bootstrap)
            try:
                admin.create_topics([NewTopic(topic, 1, 1)])
            finally:
                admin.close()
            producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks='all', retries=10,
                        max_in_flight_requests_per_connection=1, max_request_size=8388608,
                        value_serializer=lambda value: json.dumps(value, ensure_ascii=False, default=str).encode('utf-8'))
            try:
                pending = []
                for row in raw.iter_rows(named=True):
                    pending.append(producer.send(topic, value=dict(article=row,
                        bronze_reference='frozen-catalog-raw-fields/'+metadata['id'],
                        bronze_sha256=metadata['raw_sha256'], input_kind='catalog_raw_replay', schema_version=1)))
                    if len(pending) == 128:
                        for future in pending:
                            future.get(timeout=120)
                        pending = []
                for future in pending:
                    future.get(timeout=120)
                producer.flush(timeout=120)
            finally:
                producer.close(timeout=10)
            settings = dict(run_id=point, topic=topic, group=topic+'-consumer', state=str(home/'journal.duckdb'),
                            silver=str(home/'silver'), stream=str(home/'provisional.duckdb'),
                            canonical=str(home/'canonical.duckdb'), outbox=str(home/'unused_outbox.json'))
            config = home/'settings.json'
            atomic_json(config, {'experiment': str(experiment), 'settings': settings, 'bootstrap': args.bootstrap,'processor':args.processor})
            command = [sys.executable, str(Path(__file__).resolve()), '--child', str(config)]
            with (home/'process.log').open('w') as output:
                from process_tree import run_supervised
                supervision={}
                marker = None
                if point != 'none':
                    code,supervision['crashed_owner']=run_supervised(command+['--point',point],output)
                    assert code == 75, f'{point}: expected abrupt owner exit, got {code}'
                    marker = json.loads((home/'fault_marker.json').read_text())
                    assert marker['point'] == point
                    assert marker['committed'] == 0 and marker['counts']['messages'] > 0
                code,supervision['recovery_owner']=run_supervised(command,output)
                assert code == 0, f'{point}: restart failed'
                atomic_json(home/'supervision.json',supervision)
            recovered = json.loads((home/'recovery.json').read_text())
            assert recovered['outcome']['kafka_committed'] == raw.height
            assert recovered['outcome']['counts'] == {'articles': raw.height, 'messages': raw.height, 'quarantined': 0}
            catalog = pl.read_parquet(home/'silver/catalog.parquet')
            accounting = validate_outputs(catalog, keys, home/'canonical.duckdb', home/'provisional.duckdb')
            checks = {'accounting': accounting}
            report['cases'][point] = {'passed': False, 'checks': checks,'process_supervision':supervision,
                                     'recovered_processor':recovered['processor']}
            report['cases'][point]['processor_execution'] = processor_execution_proof(
                args.processor, recovered, marker)
            if control is None:
                control = home
            else:
                for mode, prefix in [('canonical', 'canonical_'), ('provisional', 'provisional_')]:
                    checks[mode] = compare_gold(control/f'{mode}.duckdb', home/f'{mode}.duckdb', prefix)
                    assert checks[mode]['passed'], f'{point}: {mode} differs after restart'
            report['cases'][point]['passed'] = True
            atomic_json(work/'fault_validation.json', report)
        report['status'] = 'passed'
    except BaseException as error:
        report.update(status='failed', error=repr(error))
        raise
    finally:
        report['production_pointer_unchanged'] = digest(pointer) == pointer_hash
        report['business_source_unchanged'] = core_fingerprint() == expected_source
        if not report['production_pointer_unchanged'] or not report['business_source_unchanged']:
            report['status'] = 'invalid'
        atomic_json(work/'fault_validation.json', report)
        destination = experiment/'fault_checks'/name
        from artifact_io import export_evidence
        export_evidence(work, destination)
        print(json.dumps({'id': name, 'status': report['status'], 'cases': list(report['cases'])}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment')
    parser.add_argument('--dataset', default='W0-500-s20261201-dated-v1')
    parser.add_argument('--bootstrap', default='kafka:9092')
    parser.add_argument('--work-root', default='/work')
    parser.add_argument('--processor',choices=['polars','spark','structured','flink','hadoop','storm','kafkastreams'],default='polars')
    parser.add_argument('--child')
    parser.add_argument('--point', default='none', choices=['none', 'after_journal', 'after_silver', 'before_publish', 'after_publish'])
    args = parser.parse_args()
    child(args.child, args.point) if args.child else run(args)
