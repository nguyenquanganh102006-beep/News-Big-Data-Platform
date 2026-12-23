"""W1 isolated Kafka fault boundaries, independent group replay and ambiguous client wait."""
import json
import os
from pathlib import Path
import sys
import time
from contextlib import closing

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from a2.state import State
from experiment import current, digest, core_fingerprint

SERVER = "p4-log:9092"


def consumer(topic, suffix="primary"):
    from kafka import KafkaConsumer, TopicPartition
    tp = TopicPartition(topic, 0)
    client = KafkaConsumer(bootstrap_servers=SERVER, group_id=topic+"-"+suffix,
                           enable_auto_commit=False, auto_offset_reset="earliest",
                           max_partition_fetch_bytes=8388608, request_timeout_ms=40000)
    client.assign([tp])
    return client, tp


def read_batch(client, tp, start, payloads):
    deadline = time.monotonic() + 90
    records = []
    while len(records) < len(payloads):
        if time.monotonic() > deadline:
            raise TimeoutError("Missing Kafka deliveries")
        records.extend(client.poll(timeout_ms=1000, max_records=len(payloads)-len(records)).get(tp, []))
    for i, (record, payload) in enumerate(zip(records, payloads)):
        if (record.topic, record.partition, record.offset, record.value) != (
                tp.topic, tp.partition, start+i, payload):
            raise ValueError("Unexpected Kafka order, offset or payload")
    return records


def publisher(**changes):
    from kafka import KafkaProducer
    return KafkaProducer(bootstrap_servers=SERVER, acks="all", retries=10, max_request_size=8388608,
                         max_in_flight_requests_per_connection=1, **changes)


def timeout_case(topic, payload, journal):
    from kafka.errors import KafkaTimeoutError
    # Force expiry of the application's wait. The underlying producer stays alive.
    client, tp = consumer(topic)
    with closing(client), closing(publisher(linger_ms=1500, batch_size=max(32768, len(payload)*2))) as sender:
        start = time.monotonic()
        future = sender.send(topic, payload, partition=0)
        try:
            future.get(timeout=0.01)
        except KafkaTimeoutError:
            waited = time.monotonic()-start
        else:
            raise AssertionError("Producer wait did not expire")
        first = read_batch(client, tp, 0, [payload])
        assert client.end_offsets([tp])[tp] == 1
        retry = sender.send(topic, payload, partition=0).get(timeout=30)
        assert retry.offset == 1
        second = read_batch(client, tp, 1, [payload])
        with closing(State(journal)) as state:
            assert state.ingest(first)["inserted"] == 1
            revision = state.meta("revision")
            assert state.ingest(second)["unchanged"] == 1 and state.meta("revision") == revision
            assert state.counts() == dict(messages=2, articles=1, quarantined=0)
            client.commit()
            assert client.committed(tp) == 2
            return dict(method="caller deadline before linger flush", elapsed_s=waited,
                        delivered_before_retry=True, revision=revision, **state.counts())


def run(exp, trial, phase):
    from auxiliary import activate_frozen
    from redis_broker_probe import raw_messages, journal_signature, kafka_control
    import re
    assert re.fullmatch(r"p4-fault-[a-f0-9]{32}", trial)
    activate_frozen(exp)
    target = exp / "kafka_checks" / trial
    work = Path("/work") / exp.name / trial
    dataset = exp / "datasets/W1-1000-s20261201-representative-v1"
    meta = json.loads((dataset / "manifest.json").read_bytes())
    assert digest(dataset / "raw.parquet") == meta["raw_sha256"]
    messages = raw_messages(dataset, meta)
    assert len(messages) == 1000
    source = core_fingerprint()
    assert source == json.loads((exp / "checkpoints.json").read_bytes())["core_sha256"]
    proof = target / (phase+".json")
    assert not proof.exists()
    result = dict(topic=trial, phase=phase, dataset_sha256=meta["raw_sha256"], core_sha256=source)
    journal = work / "journal.duckdb"
    if phase == "stage":
        from kafka.admin import KafkaAdminClient, NewTopic
        work.mkdir(parents=True, exist_ok=False)
        with closing(KafkaAdminClient(bootstrap_servers=SERVER)) as admin:
            admin.create_topics([NewTopic(t, 1, 1) for t in (trial, trial+"-retry")])
        result["control"] = kafka_control(exp, work, source, meta, messages)
        result["timeout"] = timeout_case(trial+"-retry", messages[0], work / "timeout.duckdb")
        with closing(publisher()) as sender:
            futures = [sender.send(trial, value, partition=0) for value in messages]
            assert [f.get(timeout=60).offset for f in futures] == list(range(len(messages)))
    client, tp = consumer(trial)
    with closing(client), closing(State(journal)) as state:
        assert client.end_offsets([tp])[tp] == len(messages)
        if phase == "stage":
            assert client.committed(tp) is None
            assert state.ingest(read_batch(client, tp, 0, messages[:1]))["inserted"] == 1
            client.commit()
        assert client.committed(tp) == 1
        if phase in ("before_journal", "after_journal"):
            assert state.counts()["messages"] == 1
            rows = read_batch(client, tp, 1, messages[1:513])
            if phase == "after_journal":
                assert state.ingest(rows)["inserted"] == 512
            result.update(committed=client.committed(tp), messages=state.counts()["messages"],
                          last_offset=rows[-1].offset, pid=os.getpid())
            atomic_json(proof, result)
            os._exit(75)
        if phase == "verify":
            assert state.counts()["messages"] == 513
            assert state.ingest(read_batch(client, tp, 1, messages[1:513]))["replayed"] == 512
            assert state.ingest(read_batch(client, tp, 513, messages[513:]))["inserted"] == 487
            result["signature"] = journal_signature(state.db, trial, messages)
            assert result["signature"] == json.loads((target/"stage.json").read_bytes())["control"]["signature"]
            client.commit()
            assert client.committed(tp) == 1000
            replay, other = consumer(trial, "replay")
            with closing(replay):
                assert replay.committed(other) is None
                rows = read_batch(replay, other, 0, messages)
                assert state.ingest(rows)["replayed"] == 1000
                replay.commit()
                assert replay.committed(other) == client.committed(tp) == 1000
                assert journal_signature(state.db, trial, messages) == result["signature"]
                result.update(replayed_after_crash=512, independent_replay=1000)
        else:
            assert phase == "stage"
        result.update(committed=client.committed(tp), messages=state.counts()["messages"])
    atomic_json(proof, result)


if __name__ == "__main__":
    run(current(sys.argv[1]).resolve(), *sys.argv[2:])
