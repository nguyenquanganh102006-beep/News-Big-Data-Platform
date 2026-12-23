"""W1 journal recovery with three distinct states at the Redis restart boundary."""
import argparse
import json
from pathlib import Path
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'src'), str(Path(__file__).parent)]
from a2.config import atomic_json
from a2.state import State
from experiment import current, digest, core_fingerprint
from redis_broker_probe import connect, raw_messages, journal_signature
from redis_list_broker import ListBroker


def check_boundary(broker, size, total):
    tp = (broker.topic, 0)
    counts = dict(committed=broker.committed(tp), end=broker.end_offsets([tp])[tp],
                  pending=broker.client.llen(broker.pending), ready=broker.client.llen(broker.ready),
                  digests=broker.client.hlen(broker.digests))
    expected = dict(committed=1, end=total, pending=size, ready=total-size-1, digests=total)
    if counts != expected or counts['ready'] <= 0:
        raise ValueError(f'Unexpected Redis restart boundary {counts}')
    return counts


def stage(state, broker, messages, size):
    tp = (broker.topic, 0)
    assert broker.recover() == 0
    for i, message in enumerate(messages):
        assert broker.send(i, message) == 1
    first = broker.poll(timeout_ms=0, max_records=1)[tp]
    assert state.ingest(first)['inserted'] == 1
    broker.commit()
    pending = broker.poll(timeout_ms=0)[tp]
    assert state.ingest(pending)['inserted'] == size
    # Keep this committed batch unacknowledged and leave the tail queued.
    return check_boundary(broker, size, len(messages))


def recover(state, broker, messages, size, control):
    tp = (broker.topic, 0)
    before = check_boundary(broker, size, len(messages))
    assert state.counts()['messages'] == size + 1
    assert broker.recover() == 1
    assert broker.send(0, messages[0]) == 0
    replayed = 0
    while broker.position(tp) < len(messages):
        start = broker.position(tp)
        records = broker.poll(timeout_ms=0)[tp]
        assert [r.value for r in records] == messages[start:start+size]
        stats = state.ingest(records)
        if start == 1:
            assert stats['replayed'] == size
        else:
            assert stats['inserted'] == len(records)
        replayed += stats['replayed']
        broker.commit()
    assert broker.committed(tp) == len(messages) and replayed == size
    assert broker.client.llen(broker.ready) == broker.client.llen(broker.pending) == 0
    signature = journal_signature(state.db, broker.topic, messages)
    assert signature == control
    return dict(boundary=before, replayed=replayed, committed=len(messages), signature=signature)


def run(args):
    experiment = current(args.experiment).resolve()
    target = (experiment / 'broker_checks' / args.trial).resolve()
    assert target.parent == experiment / 'broker_checks' and target.name == args.trial
    proof = target / 'broker_validation.json'
    assert digest(proof) == args.proof_sha
    original = json.loads(proof.read_text())
    assert original['trial_id'] == args.trial and original['status'] == 'passed'
    assert original['core_sha256'] == core_fingerprint()
    dataset = experiment / 'datasets/W1-1000-s20261201-representative-v1'
    info = json.loads((dataset / 'manifest.json').read_text())
    assert digest(dataset / 'raw.parquet') == original['dataset_sha256'] == info['raw_sha256']
    messages = raw_messages(dataset, info)
    assert len(messages) == 1000
    stage_path = target / 'restart_stage.json'
    output = stage_path if args.phase == 'stage' else target / 'restart_validation.json'
    assert not output.exists()
    report = dict(phase=args.phase, proof_sha256=args.proof_sha, profiles={})
    if args.phase == 'verify':
        assert digest(stage_path) == args.stage_sha
        saved = json.loads(stage_path.read_text())
        assert saved['proof_sha256'] == args.proof_sha and saved['phase'] == 'stage'
        report['stage_sha256'] = args.stage_sha
    with connect() as client:
        report['redis_run_id'] = client.info('server')['run_id']
        assert client.config_get('appendonly', 'appendfsync') == {'appendonly':'yes','appendfsync':'always'}
        if args.phase == 'verify':
            assert report['redis_run_id'] != saved['redis_run_id']
        for size in (1, 512):
            key = str(size)
            topic = 'role-p4-' + uuid4().hex if args.phase == 'stage' else saved['profiles'][key]['topic']
            broker = ListBroker(client, topic, size)
            journal = Path('/work') / experiment.name / args.trial / f'restart-{size}.duckdb'
            assert journal.exists() == (args.phase == 'verify')
            state = State(journal)
            try:
                if args.phase == 'stage':
                    result = dict(boundary=stage(state, broker, messages, size))
                else:
                    result = recover(state, broker, messages, size, original['kafka_control']['signature'])
                    assert result['boundary'] == saved['profiles'][key]['boundary']
                report['profiles'][key] = dict(topic=topic, **result)
            finally:
                state.close()
    assert digest(proof) == args.proof_sha and original['core_sha256'] == core_fingerprint()
    report['status'] = 'awaiting_restart' if args.phase == 'stage' else 'passed'
    atomic_json(output, report)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    for option in ('experiment', 'trial', 'proof-sha'):
        parser.add_argument('--' + option, required=True)
    parser.add_argument('--phase', choices=('stage', 'verify'), required=True)
    parser.add_argument('--stage-sha')
    run(parser.parse_args())
