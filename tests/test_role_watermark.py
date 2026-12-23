from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

from kafka import TopicPartition
from redis.exceptions import TimeoutError as RedisTimeoutError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from redis_watermark import WatermarkConsumer, POLL, COMMIT, RESTORE, REWIND, Producer, serialize


class Watermark(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.get.return_value = None
        self.client.eval.return_value = 0
        self.tp = TopicPartition("role-p4-" + "a" * 32, 0)
        self.source = [b"first", b"second"]
        self.owner = WatermarkConsumer(self.client, self.tp.topic, 1, self.tp.topic, lambda: iter(self.source))
        self.owner.assign([self.tp])

    def test_many_polls_one_ack(self):
        self.client.eval.side_effect = [[b"0:first"], [b"1:second"], 2]
        for value in self.source:
            self.assertEqual(self.owner.poll()[self.tp][0].value, value)
        self.assertEqual(self.owner.committed(self.tp), 0)
        self.assertEqual(self.owner.position(self.tp), 2)
        self.owner.commit()
        self.assertEqual([c.args[0] for c in self.client.eval.call_args_list], [RESTORE, POLL, POLL, COMMIT])
        self.assertEqual(self.owner.max_unacked, 2)

    def test_malformed_delivery_blocks_ack(self):
        self.client.eval.side_effect = [[b"0:first"], [b"2:bad"], 2, 0]
        self.owner.poll()
        with self.assertRaises(ValueError):
            self.owner.poll()
        with self.assertRaises(RuntimeError):
            self.owner.commit()
        self.assertEqual(self.owner.recover(), 0)
        self.assertEqual(self.owner.position(self.tp), 0)

    def test_rebuild_rejects_changed_raw_input(self):
        self.client.get.return_value = b"2"
        self.owner.recover()
        self.client.exists.return_value = False
        self.client.hmget.return_value = [b"wrong", b"hash"]
        with self.assertRaisesRegex(ValueError, "differs"):
            self.owner.seek(self.tp, 0)
        self.assertEqual(self.owner.position(self.tp), 2)
        self.assertNotIn(REWIND, [c.args[0] for c in self.client.eval.call_args_list])

    def test_producer_offset_not_advanced_on_disconnect(self):
        broker = Mock()
        broker.send.side_effect = [RedisTimeoutError(), 0]
        producer = Producer(broker, self.tp.topic, serialize)
        self.assertEqual(producer.send(self.tp.topic, {"title": "test"}).get(timeout=10).offset, 0)
        self.assertEqual(producer.retries, 1)
        self.assertEqual([c.args[0] for c in broker.send.call_args_list], [0, 0])
