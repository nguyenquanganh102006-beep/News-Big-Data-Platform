"""In-memory protocol spies only. These checks never start or contact a broker."""
import asyncio
import os
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from phase5.adapters import rabbitmq_streams as rabbit, redis_streams as redis


CONFIG = dict(name="p5-check", partitions=2, batch=8, fetch=65536, batch_bytes=16384, profile="durable")


class NoOffset(Exception):
    pass


def client_stub():
    return SimpleNamespace(
        OffsetNotFound=NoOffset,
        OffsetType=SimpleNamespace(FIRST="first", OFFSET="offset"),
        ConsumerOffsetSpecification=lambda kind, offset=None: (kind, offset),
        RawMessage=lambda body: SimpleNamespace(data=body),
        Consumer=MagicMock(return_value=AsyncMock()),
    )


def pipeline(result):
    client = MagicMock()
    pipe = client.pipeline.return_value.__aenter__.return_value = MagicMock()
    pipe.execute = AsyncMock(return_value=result)
    return client, pipe


class StreamTests(unittest.IsolatedAsyncioTestCase):
    def test_reject_foreign_namespace(self):
        for adapter in (redis.Adapter, rabbit.Adapter):
            with self.assertRaises(ValueError):
                adapter(dict(CONFIG, name="production"))

    def test_envelope(self):
        pair = (b"key\x00\xff", b"\x00value")
        self.assertEqual(rabbit.unpack(rabbit.pack(*pair)), pair)
        for damaged in (b"", b"\x00\x00\x00\x02x"):
            with self.assertRaises(ValueError):
                rabbit.unpack(damaged)

    async def test_native_confirm_not_enqueue(self):
        adapter = rabbit.Adapter(CONFIG)
        adapter.producer = AsyncMock()

        async def send(stream, messages, on_publish_confirm):
            self.assertEqual(stream, "p5-check-1")
            for i, msg in enumerate(messages):
                msg.publishing_id = i
            on_publish_confirm(SimpleNamespace(is_confirmed=True, message_id=1))
            await asyncio.sleep(0)
            on_publish_confirm(SimpleNamespace(is_confirmed=True, message_id=0))
            return [1, 0]

        items = [(1, b"a", b"one"), (1, b"a", b"two")]
        adapter.producer.send_batch.side_effect = send
        with patch.dict(sys.modules, rstream=client_stub()):
            first, second = await adapter.publish(items)
            self.assertGreaterEqual(first, second)
            adapter.producer.send_batch.side_effect = None
            adapter.producer.send_batch.return_value = []
            with self.assertRaises(RuntimeError):
                await adapter.publish(items)

    async def test_resume_and_ack_barrier(self):
        adapter = rabbit.Adapter(CONFIG)
        lib = client_stub()
        reader = lib.Consumer.return_value
        reader.query_offset.side_effect = [NoOffset(), 14, 18]
        with patch.dict(sys.modules, rstream=lib), patch.dict(
                os.environ, PHASE5_RABBIT_USER="user", PHASE5_RABBIT_PASSWORD="test"):
            await adapter.subscribe([0, 1], "group")
            first, second = reader.subscribe.call_args_list
            self.assertEqual(first.kwargs["offset_specification"], ("first", None))
            self.assertEqual(second.kwargs["offset_specification"], ("offset", 15))
            for i in (15, 18):
                await second.args[1](rabbit.pack(b"a", b"hi"), SimpleNamespace(offset=i))
            records = await adapter.consume(2, .01)
            self.assertEqual([r[3] for r in records], [15, 18])
            with self.assertRaises(ValueError):
                await adapter.acknowledge(records[1:])
            reader.store_offset.assert_not_awaited()
            await adapter.acknowledge(records)
            reader.store_offset.assert_awaited_once_with("p5-check-1", "group", 18)
            self.assertEqual(reader.query_offset.await_count, 3)
            self.assertEqual(await adapter.pending(), 0)

    async def test_redis_reclaim_then_new_and_overflow(self):
        adapter = redis.Adapter(CONFIG)
        adapter.client = AsyncMock()
        adapter.group = "group"
        stream = adapter.streams[1]
        adapter.reclaim.append((stream, b"0-0"))
        adapter.unread = {k: ">" for k in adapter.shards}
        fields = {b"k": b"article", b"v": b"payload"}
        adapter.client.xautoclaim.return_value = [b"0-0", [(b"1-0", fields)], []]
        adapter.client.xreadgroup.return_value = [
            (stream, [(b"2-0", fields)]), (adapter.streams[0], [(b"3-0", fields)])]
        self.assertEqual(await adapter.consume(1, .1), [(1, b"article", b"payload", b"1-0")])
        adapter.client.xreadgroup.assert_not_awaited()
        self.assertEqual((await adapter.consume(1, .1))[0][-1], b"2-0")
        self.assertEqual((await adapter.consume(1, .1))[0][-1], b"3-0")
        self.assertEqual(adapter.client.xreadgroup.await_count, 1)

    async def test_missing_ack_fails(self):
        adapter = redis.Adapter(CONFIG)
        adapter.group = "group"
        adapter.client, pipe = pipeline([1, 0])
        with self.assertRaises(RuntimeError):
            await adapter.acknowledge([(0, b"a", b"x", b"1-1"), (1, b"b", b"y", b"1-2")])
        self.assertEqual(pipe.xack.call_count, 2)
        adapter.client, pipe = pipeline([b"1-0"])
        times = await adapter.publish([(0, b"k", b"v")])
        self.assertEqual(len(times), 1)
        pipe.xadd.assert_called_once_with(b"p5-check:0", {b"k": b"k", b"v": b"v"})
