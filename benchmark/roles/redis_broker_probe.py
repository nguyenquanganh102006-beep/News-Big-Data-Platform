"""P4 Redis List replay and journal checks on W1 before performance trials."""
import argparse
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import shutil
import sys
import time
from uuid import uuid4
import zipfile

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'src'), str(Path(__file__).parent)]
import polars as pl
import duckdb
import redis
from a2.config import atomic_json
from a2.state import State
from auxiliary import activate_frozen
from checked_trial import load_checked
from experiment import current, core_fingerprint, digest, freeze_harness
from redis_list_broker import ListBroker
from legacy_list_control import legacy_profile


def connect():
    return redis.Redis(host='broker-redis', socket_timeout=30, socket_connect_timeout=10)


class SuppressOneReply:
    """Use a disposable connection, never a pooled application connection.

    https://redis.io/docs/latest/commands/client-reply/
    """
    def eval(self, *args):
        connection = redis.Connection(host='broker-redis', socket_connect_timeout=10,
                                      socket_timeout=1, decode_responses=False)
        try:
            connection.connect()
            connection.send_command('CLIENT', 'REPLY', 'SKIP')
            connection.send_command('EVAL', *args)
            return connection.read_response()
        finally:
            connection.disconnect()


def producer_timeout(sender, payload):
    # Suppress the response to the same Lua producer command used by the
    # normal path. Verify delivery independently before issuing any retry.
    uncertain = ListBroker(SuppressOneReply(), sender.topic, sender.batch_size)
    started = time.monotonic()
    try:
        uncertain.send(0, payload)
    except redis.exceptions.TimeoutError:
        elapsed = time.monotonic() - started
    else:
        raise AssertionError('Expected a producer socket timeout')
    tp = (sender.topic, 0)
    if (sender.end_offsets([tp])[tp] != 1 or sender.client.llen(sender.ready) != 1
            or sender.client.lindex(sender.ready, 0) != b'0:' + payload):
        raise AssertionError('No independent evidence of delivery before retry')
    if sender.send(0, payload) != 0 or sender.client.llen(sender.ready) != 1:
        raise AssertionError('Retry after ambiguous response was not idempotent')
    return dict(offset=0, timeout_seconds=elapsed, delivered_before_retry=True,
                queued_after_retry=1, method='CLIENT REPLY SKIP on dedicated Redis connection')


def raw_messages(dataset, info):
    return [json.dumps(dict(article=row, bronze_reference='frozen-catalog-raw-fields/'+info['id'],
                bronze_sha256=info['raw_sha256'], input_kind='catalog_raw_replay', schema_version=1),
                ensure_ascii=False, default=str).encode()
            for row in pl.read_parquet(dataset / 'raw.parquet').iter_rows(named=True)]


def journal_signature(db, topic, messages):
    deliveries = db.execute('''SELECT topic,partition_id,offset_id,message_fingerprint,status,
                               article_key,error FROM kafka_messages ORDER BY offset_id''').fetchall()
    expected = [(topic, 0, i, hashlib.sha256(payload).hexdigest(), 'inserted')
                for i, payload in enumerate(messages)]
    if [row[:5] for row in deliveries] != expected or any(row[6] is not None for row in deliveries):
        raise ValueError('W1 journal has different bytes, order, offsets or ingest status')
    facts = db.execute('''SELECT article_key,payload,fingerprint,bronze_reference FROM raw_articles
                          ORDER BY article_key''').fetchall()
    if [row[0] for row in facts] != sorted(row[5] for row in deliveries):
        raise ValueError('W1 delivery keys differ from materialized articles')
    # Exclude the trial-specific topic and wall-clock timestamps only.
    return dict(deliveries_sha256=hashlib.sha256(json.dumps([r[1:] for r in deliveries]).encode()).hexdigest(),
                facts_sha256=hashlib.sha256(json.dumps(facts).encode()).hexdigest())


def kafka_control(experiment, work, source, info, messages):
    origin = experiment / 'runs' / 'P0-A2-live-140639-8f85f5'
    result = load_checked(origin, source)
    assert result['trial_id'] == origin.name and result['processor'] == 'polars'
    assert result['dataset_sha256'] == info['raw_sha256'] and result['workload'] == info['id']
    assert result['kafka_committed'] == result['input_rows'] == len(messages) == 1000
    archive = experiment / 'exports' / (origin.name + '.evidence.zip')
    checksum = digest(archive)
    assert checksum == 'e4a536f80c2ad34786934cc03e7db1f9035d33daef280c49d957452d65c6bd86'
    journal = work / 'kafka_control.duckdb'
    with zipfile.ZipFile(archive) as bundle:
        assert bundle.namelist().count('journal.duckdb') == 1
        with bundle.open('journal.duckdb') as data, journal.open('xb') as output:
            shutil.copyfileobj(data, output)
    with duckdb.connect(str(journal), read_only=True) as db:
        signature = journal_signature(db, 'role-' + origin.name.lower(), messages)
    return dict(origin=origin.name, archive_sha256=checksum, journal_sha256=digest(journal),
                committed=result['kafka_committed'], signature=signature)


def crash_consumer(topic, size, journal, phase, evidence):
    """Exit without closing the journal or the Redis socket at the named boundary."""
    state = State(journal)
    broker = ListBroker(connect(), topic, size)
    assert broker.recover() == 0 and state.counts()['messages'] == 0
    records = broker.poll(timeout_ms=0)[(topic, 0)]
    assert len(records) == size
    if phase == 'after_journal':
        assert state.ingest(records)['inserted'] == size
    else:
        assert phase == 'before_journal'
    atomic_json(evidence, dict(pid=os.getpid(), phase=phase, topic=topic,
                               journal_messages=state.counts()['messages'],
                               fingerprints=[hashlib.sha256(r.value).hexdigest() for r in records]))
    os._exit(75)


def inject(sender, journal, messages, phase):
    size = sender.batch_size
    evidence = journal.with_suffix('.' + phase + '.json')
    assert not evidence.exists()
    process = multiprocessing.get_context('spawn').Process(
        target=crash_consumer, args=(sender.topic, size, journal, phase, evidence))
    process.start()
    process.join()
    assert process.exitcode == 75, (phase, process.exitcode)
    marker = json.loads(evidence.read_text())
    assert marker['pid'] == process.pid and marker['phase'] == phase and marker['topic'] == sender.topic
    assert marker['fingerprints'] == [hashlib.sha256(v).hexdigest() for v in messages[:size]]
    expected = size if phase == 'after_journal' else 0
    assert marker['journal_messages'] == expected
    assert sender.committed((sender.topic, 0)) == 0 and sender.client.llen(sender.pending) == size
    reopened = State(journal)
    try:
        assert reopened.counts()['messages'] == expected
    finally:
        reopened.close()
    return dict(phase=phase, pid=process.pid, exit_code=process.exitcode, pending=size,
                committed_offset=0, reopened_journal_messages=expected, evidence_sha256=digest(evidence))


def exercise(work, messages, size):
    topic = 'role-p4-' + uuid4().hex
    tp = (topic, 0)
    journal = work / f'journal-{size}.duckdb'
    sender = ListBroker(connect(), topic, size)
    consumer = state = None
    try:
        timeout = producer_timeout(sender, messages[0])
        for index, payload in enumerate(messages[1:size], 1):
            assert sender.send(index, payload) == 1
        try:
            sender.send(0, messages[0] + b' ')
        except redis.ResponseError as error:
            assert 'offset payload conflict' in str(error)
        else:
            raise AssertionError('Conflicting payload accepted')
        failures = [inject(sender, journal, messages, 'before_journal')]
        for index, payload in enumerate(messages[size:], size):
            assert sender.send(index, payload) == 1
        failures.append(inject(sender, journal, messages, 'after_journal'))
        state = State(journal)
        consumer = ListBroker(connect(), topic, size)
        assert consumer.recover() == 0
        batch = consumer.poll(timeout_ms=0)[tp]
        assert [r.value for r in batch] == messages[:size]
        assert state.ingest(batch)['replayed'] == size
        consumer.commit()
        consumer.commit()
        assert sender.send(0, messages[0]) == 0
        while consumer.position(tp) < len(messages):
            batch = consumer.poll(timeout_ms=0)[tp]
            assert state.ingest(batch)['inserted'] == len(batch)
            consumer.commit()
        assert not consumer.poll(timeout_ms=0)
        assert consumer.committed(tp) == consumer.end_offsets([tp])[tp] == len(messages)
        assert state.counts() == dict(messages=len(messages), articles=len(messages), quarantined=0)
        assert sender.client.llen(sender.ready) == sender.client.llen(sender.pending) == 0
        return dict(batch_size=size, committed=len(messages), replayed=size, topic=topic, faults=failures,
                    producer_timeout=timeout,
                    signature=journal_signature(state.db, topic, messages))
    finally:
        if state is not None:
            state.close()
        if consumer is not None:
            consumer.close()
        sender.close()


def run(args):
    experiment = current(args.experiment).resolve()
    source = core_fingerprint()
    assert source == json.loads((experiment / 'checkpoints.json').read_text())['core_sha256']
    activate_frozen(experiment)
    assert args.origin == 'W1-1000-s20261201-representative-v1'
    dataset = experiment / 'datasets' / args.origin
    info = json.loads((dataset / 'manifest.json').read_text())
    raw = dataset / 'raw.parquet'
    assert digest(raw) == info['raw_sha256']
    pointer = ROOT / 'data_artifacts/dashboard_current.json'
    pointer_sha = digest(pointer)
    name = 'P4-redis-' + uuid4().hex[:12]
    work = Path('/work') / experiment.name / name
    target = experiment / 'broker_checks' / name
    for path in (work, target):
        path.mkdir(parents=True, exist_ok=False)
    report = dict(status='running', trial_id=name, core_sha256=source, candidate='redis-list-journal',
                  ranking_eligible=False, dataset_sha256=info['raw_sha256'], profiles=[],
                  harness_sha256=freeze_harness(target),
                  scope='W1 suppressed producer response and consumer exits before and after DuckDB journal commit. '
                        'Broker restart, Silver/Gold and throughput are separate experiments.')
    try:
        with connect() as client:
            assert client.info('server')['redis_version'] == '7.4.2'
            config = client.config_get('appendonly', 'appendfsync', 'no-appendfsync-on-rewrite', 'maxmemory-policy')
            assert config == {'appendonly':'yes', 'appendfsync':'always',
                              'no-appendfsync-on-rewrite':'no', 'maxmemory-policy':'noeviction'}
            report['redis_config'] = config
        messages = raw_messages(dataset, info)
        report['kafka_control'] = kafka_control(experiment, work, source, info, messages)
        legacy_state = State(work / 'legacy.duckdb')
        try:
            with redis.Redis(host='broker-redis', decode_responses=True, socket_timeout=30,
                             socket_connect_timeout=10) as legacy_client:
                legacy = legacy_profile(legacy_client, messages, legacy_state, journal_signature)
                report['legacy'] = legacy
                assert legacy['signature'] == report['kafka_control']['signature']
                report['legacy_journal_equal'] = True
                report['legacy_recovery_order_gate'] = (
                    'passed' if legacy['recovery']['strict_fifo_preserved'] else 'failed')
        finally:
            legacy_state.close()
        for size in (1, 512):
            profile = exercise(work, messages, size)
            report['profiles'].append(profile)
            assert profile['signature'] == report['kafka_control']['signature']
        report.update(status='passed', journal_equal=True, kafka_journal_equal=True,
                      replay_checked=True, consumer_crash_checked=True, producer_timeout_checked=True)
    except BaseException as error:
        report.update(status='failed', error=repr(error))
        raise
    finally:
        report['business_source_unchanged'] = core_fingerprint() == source
        report['production_pointer_unchanged'] = digest(pointer) == pointer_sha
        report['input_unchanged'] = digest(raw) == info['raw_sha256']
        if not all(report[k] for k in ('business_source_unchanged','production_pointer_unchanged','input_unchanged')):
            report['status'] = 'invalid'
        atomic_json(target / 'broker_validation.json', report)
    assert report['status'] == 'passed'


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--origin', required=True)
    run(parser.parse_args())
