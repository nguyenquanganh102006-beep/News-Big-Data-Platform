"""RabbitMQ Stream protocol via rstream. A physical stream per ordered shard."""
import asyncio
from collections import defaultdict, deque
import os
import re
import struct
from time import perf_counter


MAX_FRAME = 8 * 1024 * 1024


def pack(key, payload):
    return struct.pack(">I", len(key)) + key + payload


def unpack(data):
    if len(data) < 4:
        raise ValueError("Truncated stream envelope")
    end = 4 + struct.unpack_from(">I", data)[0]
    if end > len(data):
        raise ValueError("Truncated stream key")
    return data[4:end], data[end:]


class Adapter:
    def __init__(self, config):
        if not re.fullmatch("p5-[a-z0-9-]+", config["name"]):
            raise ValueError("Unsafe RabbitMQ namespace")
        self.config = config
        self.streams = {i: f"{config['name']}-{i}" for i in range(config["partitions"])}
        self.producer = self.consumer = None
        self.queue = asyncio.Queue(maxsize=max(config["batch"] * 2, 16))
        self.inflight = defaultdict(deque)

    @staticmethod
    def options():
        return dict(host="rabbitmq", port=5552, username=os.environ["PHASE5_RABBIT_USER"],
                    password=os.environ["PHASE5_RABBIT_PASSWORD"], frame_max=MAX_FRAME)

    async def writer(self):
        if self.producer is None:
            from rstream import Producer
            self.producer = Producer(**self.options())
            await self.producer.start()
        return self.producer

    async def connect_writer(self):
        await self.writer()

    async def create(self):
        producer = await self.writer()
        for stream in self.streams.values():
            await producer.create_stream(stream, arguments={
                "initial-cluster-size": "1", "stream-max-segment-size-bytes": str(64 * 1024**2)})

    async def delete(self):
        producer = await self.writer()
        for stream in self.streams.values():
            await producer.delete_stream(stream, missing_ok=True)

    async def send(self, shard, batch, times):
        from rstream import RawMessage
        # send_batch returns an unordered list of IDs, not confirmations. rstream
        # assigns the actual broker publishing ID to each RawMessage before send.
        messages = [RawMessage(body) for _, body in batch]
        replies = {}
        ready = asyncio.get_running_loop().create_future()

        def confirmed(status):
            if ready.done():
                return
            if not status.is_confirmed:
                ready.set_exception(RuntimeError(f"RabbitMQ publish rejected {status.response_code}"))
                return
            replies[status.message_id] = perf_counter()
            if len(replies) == len(messages):
                ready.set_result(None)

        ids = await self.producer.send_batch(self.streams[shard], messages, on_publish_confirm=confirmed)
        if len(ids) != len(messages):
            raise RuntimeError("Incomplete RabbitMQ publication")
        await asyncio.wait_for(ready, timeout=60)
        for (i, _), msg in zip(batch, messages):
            times[i] = replies[msg.publishing_id]

    async def publish(self, items):
        await self.writer()
        times = [None] * len(items)
        grouped = defaultdict(list)
        for index, (shard, key, value) in enumerate(items):
            grouped[shard].append((index, pack(key, value)))

        async def transmit(shard, rows):
            batch = []
            frame_size = 32
            for i, data in rows:
                size = len(data) + 12  # publishing ID and entry size
                if size + 32 > MAX_FRAME:
                    raise ValueError("RabbitMQ entry exceeds negotiated frame budget")
                if batch and (len(batch) >= self.config["batch"] or
                              frame_size + size > min(MAX_FRAME, self.config["batch_bytes"])):
                    await self.send(shard, batch, times)
                    batch = []
                    frame_size = 32
                batch.append((i, data))
                frame_size += size
            if batch:
                await self.send(shard, batch, times)

        await asyncio.gather(*(transmit(p, rows) for p, rows in grouped.items()))
        return times

    async def subscribe(self, shards, group):
        from rstream import Consumer, ConsumerOffsetSpecification, OffsetNotFound, OffsetType
        self.group = group
        self.consumer = Consumer(**self.options())
        await self.consumer.start()
        for shard in shards:
            stream = self.streams[shard]
            try:
                previous = await self.consumer.query_offset(stream, group)
                spec = ConsumerOffsetSpecification(OffsetType.OFFSET, previous + 1)
            except OffsetNotFound:
                spec = ConsumerOffsetSpecification(OffsetType.FIRST)

            async def receive(data, context, p=shard):
                await self.queue.put((p, data, context.offset))

            # Credit units are chunks. The byte budget is a tuning hint, not a fetch cap.
            await self.consumer.subscribe(stream, receive, subscriber_name=group,
                                          initial_credit=max(1, self.config["fetch"] // 65536),
                                          offset_specification=spec)

    async def consume(self, limit, timeout):
        try:
            item = self.queue.get_nowait() if not self.queue.empty() else await asyncio.wait_for(
                self.queue.get(), timeout)
        except asyncio.TimeoutError:
            return []
        result = []
        while True:
            shard, data, offset = item
            key, payload = unpack(data)
            result.append((shard, key, payload, offset))
            self.inflight[shard].append(offset)
            if len(result) >= limit or self.queue.empty():
                return result
            item = self.queue.get_nowait()

    async def acknowledge(self, records):
        requested = defaultdict(list)
        for shard, _, _, offset in records:
            requested[shard].append(offset)
        for shard, offsets in requested.items():
            if list(self.inflight[shard])[:len(offsets)] != offsets:
                raise ValueError("Cannot advance a RabbitMQ checkpoint over an unacknowledged record")
        for shard, offsets in requested.items():
            await asyncio.wait_for(self.checkpoint(self.streams[shard], offsets[-1]), 30)
            for _ in offsets:
                self.inflight[shard].popleft()

    async def checkpoint(self, stream, offset):
        from rstream import OffsetNotFound
        # STORE_OFFSET has no response. A QUERY_OFFSET round trip verifies
        # broker visibility; it cannot prove survival of a power loss.
        await self.consumer.store_offset(stream, self.group, offset)
        while True:
            try:
                seen = await self.consumer.query_offset(stream, self.group)
                if seen == offset:
                    return
                if seen > offset:
                    raise RuntimeError("Another consumer advanced this checkpoint")
            except OffsetNotFound:
                pass
            await asyncio.sleep(0.005)

    async def pending(self):
        return sum(map(len, self.inflight.values()))

    async def close(self):
        if self.consumer is not None:
            await self.consumer.close()
            self.consumer = None
        if self.producer is not None:
            await self.producer.close()
            self.producer = None
        self.inflight.clear()
        self.queue = asyncio.Queue(maxsize=self.queue.maxsize)
