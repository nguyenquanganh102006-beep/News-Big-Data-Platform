"""Redis Streams. One owner per key shard. The runner fences the prior owner before takeover."""
import math
import re
from collections import defaultdict, deque
from time import perf_counter
from uuid import uuid4


class Adapter:
    def __init__(self, config):
        if not re.fullmatch("p5-[a-z0-9-]+", config["name"]):
            raise ValueError("Unsafe Redis namespace")
        self.config = config
        self.streams = {i: f"{config['name']}:{i}".encode() for i in range(config["partitions"])}
        self.shards = {key: i for i, key in self.streams.items()}
        self.consumer = uuid4().hex
        self.client = None
        self.unread = {}
        self.reclaim = deque()
        self.buffer = deque()

    def connection(self):
        if self.client is None:
            from redis.asyncio import Redis
            from redis.backoff import NoBackoff
            from redis.asyncio.retry import Retry
            # A network retry of an uncertain XADD can insert a second, unordered copy.
            self.client = Redis(host="redis", port=6379, decode_responses=False,
                                retry=Retry(NoBackoff(), 0), socket_connect_timeout=10)
        return self.client

    async def connect_writer(self):
        await self.connection().ping()

    async def create(self):
        client = self.connection()
        conf = await client.config_get("appendonly", "appendfsync", "maxmemory-policy")
        expected = {"baseline": "everysec", "durable": "always"}[self.config["profile"]]
        if (conf.get("appendonly") != "yes" or conf.get("appendfsync") != expected
                or conf.get("maxmemory-policy") != "noeviction"):
            raise RuntimeError("Wrong Redis persistence or eviction profile")
        if await client.exists(*self.streams.values()):
            raise RuntimeError("Redis stream namespace already in use")
        # An empty stream can be created with MKSTREAM. Remove the bootstrap group
        # so it cannot skew XPENDING, lag, or group memory accounting.
        async with client.pipeline(transaction=True) as pipe:
            for key in self.streams.values():
                pipe.xgroup_create(key, "bootstrap", id="0-0", mkstream=True)
                pipe.xgroup_destroy(key, "bootstrap")
            await pipe.execute()

    async def delete(self):
        await self.connection().delete(*self.streams.values())

    async def publish(self, items):
        if not items:
            return []
        async with self.connection().pipeline(transaction=False) as pipe:
            for shard, key, payload in items:
                pipe.xadd(self.streams[shard], {b"k": key, b"v": payload})
            ids = await pipe.execute()
            # redis-py exposes responses at the pipeline barrier, not individually.
            confirmed = perf_counter()
        if len(ids) != len(items) or not all(ids):
            raise RuntimeError("Unconfirmed XADD")
        return [confirmed] * len(ids)

    async def subscribe(self, shards, group):
        from redis.exceptions import ResponseError
        self.group = group
        for shard in shards:
            key = self.streams[shard]
            try:
                await self.connection().xgroup_create(key, group, id="0-0")
            except ResponseError as exc:
                if not str(exc).startswith("BUSYGROUP"):
                    raise
                self.reclaim.append((key, b"0-0"))
            self.unread[key] = ">"

    def append(self, key, rows):
        for position, fields in rows:
            self.buffer.append((self.shards[key], fields[b"k"], fields[b"v"], position))

    async def consume(self, limit, timeout):
        if not self.unread:
            # A scale probe can allocate more readers than physical shards.
            return []
        # Reclaim each PEL in stream ID order before admitting any fresh messages.
        while self.reclaim and not self.buffer:
            key, cursor = self.reclaim.popleft()
            next_id, rows, deleted = await self.client.xautoclaim(
                key, self.group, self.consumer, min_idle_time=0, start_id=cursor, count=limit)
            if deleted:
                raise RuntimeError("Lost Redis PEL entries")
            if next_id != b"0-0":
                self.reclaim.appendleft((key, next_id))
            self.append(key, rows)
        if not self.buffer:
            # COUNT applies separately to each input stream. Preserve overflow.
            responses = await self.client.xreadgroup(
                self.group, self.consumer, self.unread, count=limit,
                block=math.ceil(timeout * 1000) if timeout > 0 else None)
            for key, rows in responses:
                self.append(key, rows)
        return [self.buffer.popleft() for _ in range(min(limit, len(self.buffer)))]

    async def acknowledge(self, records):
        by_key = defaultdict(list)
        for shard, _, _, position in records:
            by_key[self.streams[shard]].append(position)
        async with self.client.pipeline(transaction=False) as pipe:
            for key, ids in by_key.items():
                pipe.xack(key, self.group, *ids)
            results = await pipe.execute()
        if results != [len(ids) for ids in by_key.values()]:
            raise RuntimeError("Incomplete XACK")

    async def pending(self):
        async with self.client.pipeline(transaction=False) as pipe:
            for key in self.unread:
                pipe.xpending(key, self.group)
            return sum(r["pending"] for r in await pipe.execute())

    async def close(self):
        if self.client is not None:
            await self.client.aclose()
            self.client = None
        self.buffer.clear()
        self.unread.clear()
        self.reclaim.clear()
