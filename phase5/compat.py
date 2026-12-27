"""One isolated kafka-python A2 API probe. No imports of the production scheduler."""
import asyncio
import hashlib
import json
import re
from time import monotonic


def serialize(value):
    return json.dumps(value, ensure_ascii=False, default=str, allow_nan=False).encode("utf-8")


def probe(config, item):
    broker, name = config["broker"], config["name"]
    if broker not in ("kafka", "redpanda") or not re.fullmatch("p5-[a-z0-9-]+", name):
        raise ValueError("Expected a Phase 5 Kafka-compatible topic")
    payload = item[2][8:]  # the benchmark ID is not part of a production A2 message
    envelope = json.loads(payload)
    if envelope.get("schema_version") != 1 or not isinstance(envelope.get("article"), dict):
        raise ValueError("Invalid A2 envelope")
    if serialize(envelope) != payload:
        raise ValueError("Fixture bytes disagree with the A2 serializer")
    import kafka
    bootstrap = broker + ":9092"
    producer = kafka.KafkaProducer(bootstrap_servers=bootstrap, acks="all", retries=10,
                                   api_version_auto_timeout_ms=15000,
                                   max_in_flight_requests_per_connection=1, max_request_size=8388608,
                                   value_serializer=serialize)
    try:
        # publish_bronze sends value only. Do not substitute the benchmark's article key.
        result = producer.send(name, value=envelope).get(timeout=120)
        if result.topic != name or result.partition not in range(config["partitions"]) or result.offset != 0:
            raise ValueError("Unexpected ACK coordinates or reused topic")
    finally:
        producer.close(timeout=10)
    # Production has a single partition. In a multi-partition trial follow
    # the actual unkeyed ACK partition instead of assuming partition zero.
    tp = kafka.TopicPartition(name, result.partition)
    group = name + "-compat"
    for identity, resumed in ((group, False), (group, True), (group + "-replay", False)):
        consumer = kafka.KafkaConsumer(bootstrap_servers=bootstrap, group_id=identity,
                                       api_version_auto_timeout_ms=15000,
                                       enable_auto_commit=False, auto_offset_reset="none", max_poll_records=512,
                                       max_poll_interval_ms=1800000, max_partition_fetch_bytes=8388608,
                                       request_timeout_ms=40000, session_timeout_ms=30000)
        try:
            consumer.assign([tp])
            committed = consumer.committed(tp)
            if committed != (1 if resumed else None):
                raise ValueError("Missing checkpoint or reused consumer group")
            consumer.seek(tp, committed or 0)
            if resumed:
                if consumer.poll(timeout_ms=250, max_records=512):
                    raise ValueError("Acknowledged item redelivered on restart")
            else:
                end = monotonic() + 30
                while True:
                    batch = consumer.poll(timeout_ms=1000, max_records=512)
                    if batch:
                        break
                    if monotonic() >= end:
                        raise TimeoutError("A2 compatibility delivery stalled")
                if set(batch) != {tp} or len(batch[tp]) != 1:
                    raise ValueError("Unexpected compatibility batch")
                row = batch[tp][0]
                if (row.topic, row.partition, row.offset, row.key, row.value) != (
                        name, result.partition, result.offset, None, payload):
                    raise ValueError("A2 message or identity mismatch")
                consumer.commit()
            if consumer.position(tp) != 1 or consumer.end_offsets([tp])[tp] != 1 or consumer.committed(tp) != 1:
                raise ValueError("A2 checkpoint or lag mismatch")
        finally:
            consumer.close(autocommit=False)
    return dict(client="kafka-python", version=kafka.__version__, broker=broker, unkeyed=True,
                partition=result.partition, offset=result.offset, committed=1, restart_ok=True,
                replay_ok=True, payload_sha256=hashlib.sha256(payload).hexdigest())


async def compatibility(config, item):
    return await asyncio.to_thread(probe, config, item)
