"""Wire envelope and logical oracle. All timestamps are local monotonic seconds."""
from hashlib import sha256
from importlib import import_module
import json
import math
import tempfile
from pathlib import Path
from struct import pack, unpack_from
from typing import Protocol
import zlib

Item = tuple[int, bytes, bytes]
Row = tuple[int, bytes, bytes, object]


class Broker(Protocol):
    async def create(self): ...
    async def publish(self, items: list[Item]) -> list[float]: ...
    async def subscribe(self, shards: list[int], group: str): ...
    async def consume(self, limit: int, timeout: float) -> list[Row]: ...
    async def acknowledge(self, records: list[Row]): ...
    async def close(self): ...
    async def delete(self): ...


def adapter(config) -> Broker:
    module = {"kafka":"kafka", "redpanda":"kafka", "redis":"redis_streams",
              "rabbitmq":"rabbitmq_streams"}[config["broker"]]
    return import_module("phase5.adapters."+module).Adapter(config)


def fixture(job, config):
    from .prepare import records
    return Dataset(records(job.size, Path("/fixtures")), job.count, config["partitions"])


class WireItems:
    """Keep routing metadata resident and fetch overflow only for publish batches."""
    def __init__(self, memory_limit):
        self.free = memory_limit
        self.routing = []
        self.slots = []
        self.file = None
        self.spilled = 0

    def append(self, shard, key, wire):
        if len(wire)<=self.free:
            self.slots.append(wire)
            self.free -= len(wire)
        else:
            if self.file is None:
                self.file = tempfile.TemporaryFile()
            self.file.write(wire)
            self.slots.append((self.spilled, len(wire)))
            self.spilled += len(wire)
        self.routing.append((shard,key))

    def __len__(self):
        return len(self.slots)

    def __getitem__(self, index):
        if isinstance(index, slice):
            return [self[i] for i in range(*index.indices(len(self)))]
        wire = self.slots[index]
        if isinstance(wire, tuple):
            offset, length = wire
            self.file.seek(offset)
            wire = self.file.read(length)
            if len(wire)!=length:
                raise OSError("truncated temporary message")
        return (*self.routing[index],wire)

    def close(self):
        if self.file is not None:
            self.file.close()
        self.slots.clear()
        self.routing.clear()


class Dataset:
    def __init__(self, rows, n, partitions, *, memory_limit=384*1024**2):
        self.items, self.trace, self.checks = WireItems(memory_limit), [], []
        self.routing = self.items.routing
        self.volume = 0
        try:
            for i, (key, payload, delay) in enumerate(rows):
                self.volume += len(payload)
                if len(payload)>7500000:
                    raise ValueError("payload safety limit exceeded")
                self.items.append(zlib.crc32(key)%partitions,key,pack(">Q",i)+payload)
                self.checks.append(sha256(payload).digest())
                self.trace.append(delay)
                if i+1 == n:
                    break
            if len(self.items)!=n or self.trace != sorted(self.trace):
                raise ValueError("bad input count or trace")
            if self.items.file is not None:
                self.items.file.flush()
            self.spilled_bytes = self.items.spilled
        except BaseException:
            self.close()
            raise

    def close(self):
        self.items.close()

    def validate(self, row):
        shard, key, wire, _ = row
        i = unpack_from(">Q",wire)[0] if wire and len(wire)>=8 else -1
        if not (0 <= i < len(self.items) and self.routing[i]==(shard,key)
                and sha256(wire[8:]).digest()==self.checks[i]):
            raise ValueError("corrupt message, key, shard or ID")
        json.loads(wire[8:])
        return i


def latency(values):
    a = sorted(x*1000 for x in values)
    if not a:
        return None
    return {f"p{p}":a[math.ceil(len(a)*p/100)-1] for p in (50,95,99)} | {"max":a[-1]}


class Ledger:
    def __init__(self, data):
        self.data = data
        self.n = len(data.items)
        self.due, self.sent, self.confirmed = {}, {}, {}
        self.received, self.committed, self.last = {}, {}, {}
        self.duplicates = self.ordering = self.corrupt = self.failed_ack = 0
        self.redelivered = []
        self.errors = {}

    def receive(self, rows, now):
        ids = []
        for row in rows:
            try:
                i = self.data.validate(row)
            except ValueError:
                self.corrupt += 1
                raise
            key = row[1]
            if i in self.received:
                self.duplicates += 1
                self.redelivered.append(i)
            elif i <= self.last.get(key,-1):
                self.ordering += 1
            self.last[key] = max(self.last.get(key,-1),i)
            self.received.setdefault(i,now)
            ids.append(i)
        return ids

    def status(self):
        return dict(expected=self.n, received=len(self.received), acknowledged=len(self.committed),
                    missing=self.n-len(self.received), pending=self.n-len(self.committed),
                    corrupt=self.corrupt, ordering=self.ordering, duplicates=self.duplicates,
                    failed_ack=self.failed_ack, producer_retries=None, consumer_retries=None,
                    missing_sample=[i for i in range(self.n) if i not in self.received][:10],
                    duplicate_sample=self.redelivered[:10])

    def check(self, allowed=()):
        if (len(self.committed)!=self.n or len(self.received)!=self.n or self.ordering
                or self.corrupt or self.failed_ack or any(i not in allowed for i in self.redelivered)):
            raise ValueError("delivery contract failed")

    def metrics(self, start, end, publish, consume):
        result = self.status()
        def rate(points):
            return self.n/max(1e-9,max(points.values())-start)
        def diff(points, base):
            return latency(t-base[i] for i,t in points.items())
        due = self.due if publish else dict.fromkeys(self.received,start)
        result.update(seconds=end-start, payload_bytes=self.data.volume, accepted_s=None,
                      timeouts=0, failed_publish=0 if publish else None)
        if publish:
            result.update(offered_s=self.n/max(1e-9,max(due.values())-start) if max(due.values())>start else None,
                          published_s=rate(self.confirmed), publish_ms=diff(self.confirmed,self.sent),
                          schedule_delay_ms=diff(self.sent,due),
                          publisher_wait_message_s=sum(self.sent[i]-t for i,t in due.items()))
        if consume:
            result.update(delivered_s=rate(self.received), acked_s=rate(self.committed),
                          delivery_ms=diff(self.received,due), ack_ms=diff(self.committed,due),
                          consumer_commit_ms=diff(self.committed,self.received))
            if publish:
                result.update(send_to_receive_ms=diff(self.received,self.sent),
                              send_to_ack_ms=diff(self.committed,self.sent))
        for k in ("published","acked","delivered"):
            if k+"_s" in result:
                result[k+"_MB_s"]=result[k+"_s"]*self.data.volume/self.n/1e6
        # Backlog includes scheduled demand. Logical consumer lag counts confirmed,
        # not-yet-committed IDs even when consumer ACK precedes publisher callback.
        events = []
        for i,t in due.items():
            done = self.committed[i] if consume else self.confirmed[i]
            events.extend(((t,1,0,0),(done,-1,0,0)))
            if publish:
                events.extend(((self.sent[i],0,1,0),(self.confirmed[i],0,-1,0)))
            known = self.confirmed[i] if publish else start
            if consume and known<done:
                events.extend(((known,0,0,1),(done,0,0,-1)))
        level = inflight = lag = peak = flight_peak = lag_peak = 0
        timeline = []
        for t,x,y,z in sorted(events):
            level += x
            inflight += y
            lag += z
            peak,flight_peak,lag_peak = max(peak,level),max(flight_peak,inflight),max(lag_peak,lag)
            if not timeline or t-start-timeline[-1][0]>=.1:
                timeline.append([t-start,level])
        timeline.append([end-start,level])
        return result | dict(backlog=timeline,backlog_peak=peak,inflight_peak=flight_peak if publish else None,
                             lag_peak=lag_peak if consume else None,drain_s=end-max(due.values()))
