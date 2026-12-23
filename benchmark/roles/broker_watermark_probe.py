"""Exercise multi-poll Redis recovery before running P4 under Runtime."""
from pathlib import Path
import sys
from uuid import uuid4

sys.path[:0] = [str(Path(__file__).resolve().parents[2] / "src"), str(Path(__file__).parent)]
import redis
from kafka import TopicPartition
from a2.config import atomic_json
from experiment import current, core_fingerprint, digest
from redis_watermark import WatermarkConsumer, ListBroker


def probe(client, size):
    topic = "role-p4-" + uuid4().hex
    tp = TopicPartition(topic, 0)
    sender = ListBroker(client, topic, size)
    messages = [str(i).encode() + b":\x00\r\n" for i in range(1031)]

    def start():
        consumer = WatermarkConsumer(client, topic, size, topic, lambda: iter(messages))
        consumer.assign([tp])
        return consumer

    def take(consumer, count):
        rows = []
        while len(rows) < count:
            batch = consumer.poll(timeout_ms=0, max_records=count-len(rows))[tp]
            assert 0 < len(batch) <= size
            rows.extend(batch)
        assert [row.offset for row in rows] == list(range(count))
        assert [row.value for row in rows] == messages[:count]

    try:
        for i, payload in enumerate(messages[:-1]):
            assert sender.send(i, payload) == 1
        first = start()
        take(first, 1025)
        assert first.committed(tp) == 0 and client.llen(sender.pending) == 1025
        assert sender.send(1030, messages[-1]) == 1
        restarted = start()
        assert restarted.position(tp) == 0
        take(restarted, len(messages))
        restarted.commit()
        restarted.commit()
        assert restarted.committed(tp) == len(messages)
        assert not client.exists(sender.ready, sender.pending)
        restarted.seek(tp, 0)
        take(restarted, len(messages))
        restarted.commit()
        assert restarted.committed(tp) == len(messages)
        changed = start()
        messages[-1] = b"wrong"
        try:
            changed.seek(tp, 0)
        except ValueError as exc:
            assert "differs" in str(exc)
        else:
            raise AssertionError("Changed Bronze replay accepted")
        assert changed.committed(tp) == len(messages) and not client.exists(sender.ready, sender.pending)
        return dict(batch_limit=size, pending_at_restart=1025, recovered=1031, replayed=1031,
                    duplicate_ack_safe=True, changed_replay_rejected=True)
    finally:
        client.delete(sender.ready, sender.pending, sender.digests, sender.ack, sender.end, sender.ready + ":replay")


if __name__ == "__main__":
    exp = current(sys.argv[1]).resolve()
    directory = exp / "watermark_checks" / uuid4().hex
    directory.mkdir(parents=True)
    with redis.Redis(host="broker-redis", socket_timeout=30, socket_connect_timeout=10) as client:
        assert client.info("server")["redis_version"] == "7.4.2"
        checks = [probe(client, size) for size in (1, 512)]
    atomic_json(directory / "watermark.json", dict(status="passed", profiles=checks,
                core_sha256=core_fingerprint(), adapter_sha256=digest(Path(__file__).with_name("redis_watermark.py"))))
