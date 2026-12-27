"""Check the kafka-python probe boundaries with protocol spies, never a live service."""
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from phase5.compat import compatibility, serialize


class CompatibilityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.config = dict(name="p5-check", partitions=1, broker="redpanda")
        self.value = dict(schema_version=1, article={"title": "Tuyến đường"})
        self.item = (0, b"route", bytes(8) + serialize(self.value))
        self.lib = lib = MagicMock(__version__="test")
        tp = ("p5-check", 0)
        lib.TopicPartition.return_value = tp
        self.publisher = lib.KafkaProducer.return_value
        self.publisher.send.return_value.get.return_value = SimpleNamespace(
            topic=tp[0], partition=0, offset=0)
        self.readers = [MagicMock() for _ in range(3)]
        lib.KafkaConsumer.side_effect = self.readers
        for i, consumer in enumerate(self.readers):
            consumer.committed.side_effect = [1 if i == 1 else None, 1]
            consumer.position.return_value = 1
            consumer.end_offsets.return_value = {tp: 1}
            row = SimpleNamespace(topic=tp[0], key=None, value=serialize(self.value), partition=0, offset=0)
            consumer.poll.return_value = {} if i == 1 else {tp: [row]}

    async def test_a2_commit_restart_and_fresh_group(self):
        with patch.dict(sys.modules, kafka=self.lib):
            stats = await compatibility(self.config, self.item)
        self.assertTrue(stats["replay_ok"])
        self.publisher.send.assert_called_once_with("p5-check", value=self.value)
        self.publisher.send.return_value.get.assert_called_once_with(timeout=120)
        self.assertEqual(self.lib.KafkaProducer.call_args.kwargs["acks"], "all")
        calls = self.lib.KafkaConsumer.call_args_list
        self.assertEqual(calls[0].kwargs["group_id"], calls[1].kwargs["group_id"])
        self.assertNotEqual(calls[0].kwargs["group_id"], calls[2].kwargs["group_id"])
        self.assertTrue(all(not c.kwargs["enable_auto_commit"] for c in calls))
        self.assertEqual([r.commit.call_count for r in self.readers], [1, 0, 1])
        self.assertEqual([r.seek.call_args.args[1] for r in self.readers], [0, 1, 0])

    async def test_corrupted_delivery_does_not_commit(self):
        self.config["broker"] = "kafka"
        consumer = self.readers[0]
        consumer.poll.return_value[("p5-check", 0)][0].value = b"truncated"
        with patch.dict(sys.modules, kafka=self.lib), self.assertRaises(ValueError):
            await compatibility(self.config, self.item)
        consumer.commit.assert_not_called()
        consumer.close.assert_called_once_with(autocommit=False)

    async def test_reject_production_namespace_before_connecting(self):
        with patch.dict(sys.modules, kafka=self.lib), self.assertRaises(ValueError):
            await compatibility(dict(self.config, name="production"), self.item)
        self.lib.KafkaProducer.assert_not_called()
