"""P4 Redis List adapter for a private, single-owner A2 Runtime.

Unlike the one-poll crash probe, Runtime.drain() can perform many polls before
publishing and committing one closed watermark. No ACK occurs inside poll().
"""
from hashlib import sha256
import json
import time
from types import SimpleNamespace
from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError

from redis_list_broker import ListBroker, Record


POLL = """
local ack = tonumber(redis.call('GET',KEYS[3]) or '0')
if ack + redis.call('LLEN',KEYS[2]) ~= tonumber(ARGV[1]) then
  return redis.error_reply('unexpected consumer position')
end
local rows = {}
for i=1,tonumber(ARGV[2]) do
  local row = redis.call('LMOVE',KEYS[1],KEYS[2],'RIGHT','LEFT')
  if not row then break end
  rows[i] = row
end
return rows
"""

COMMIT = """
local target = tonumber(ARGV[1])
local ack = tonumber(redis.call('GET',KEYS[1]) or '0')
local n = redis.call('LLEN',KEYS[2])
if target ~= ack + n then return redis.error_reply('watermark mismatch') end
if n == 0 then return target end
if string.match(redis.call('LINDEX',KEYS[2],-1),'^(%d+):') ~= tostring(ack)
or string.match(redis.call('LINDEX',KEYS[2],0),'^(%d+):') ~= tostring(target-1)
then return redis.error_reply('delivery endpoints mismatch') end
redis.call('SET',KEYS[1],ARGV[1])
redis.call('DEL',KEYS[2])
return target
"""

RESTORE = """
local n = math.min(512,redis.call('LLEN',KEYS[2]))
for i=1,n do redis.call('LMOVE',KEYS[2],KEYS[1],'LEFT','RIGHT') end
return redis.call('LLEN',KEYS[2])
"""

REWIND = """
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('GET',KEYS[2]) ~= ARGV[1]
or redis.call('LLEN',KEYS[3]) ~= 0 or redis.call('LLEN',KEYS[4]) ~= 0
or redis.call('LLEN',KEYS[5]) ~= tonumber(ARGV[1])
then return redis.error_reply('cannot replay an incomplete watermark') end
redis.call('RENAME',KEYS[5],KEYS[3])
redis.call('SET',KEYS[1],0)
return 1
"""


def serialize(value):
    return json.dumps(value, ensure_ascii=False, default=str).encode("utf-8")


class WatermarkConsumer(ListBroker):
    def __init__(self, client, namespace, batch_size, logical_topic, replay_source=None):
        super().__init__(client, namespace, batch_size)
        self.logical = logical_topic
        self.replay_source = replay_source
        self.assigned = None
        self.rebuild_s = None
        self.polls = self.deliveries = self.commits = 0
        self.max_unacked = 0
        self.confirmed = None
        self.invalid = False

    def assign(self, partitions):
        if list(partitions) != [(self.logical, 0)]:
            raise ValueError("Only the trial partition is available")
        self.assigned = partitions[0]
        self.recover()

    def recover(self):
        while self.client.eval(RESTORE, 2, self.ready, self.pending):
            pass
        self.next_offset = self.confirmed = int(self.client.get(self.ack) or 0)
        self.invalid = False
        return self.next_offset

    def position(self, tp):
        if self.assigned is None or tp != self.assigned:
            raise ValueError("Unassigned partition")
        return self.next_offset

    def end_offsets(self, partitions):
        if self.assigned is None or list(partitions) != [self.assigned]:
            raise ValueError("Unexpected watermark request")
        return {self.assigned: int(self.client.get(self.end) or 0)}

    def poll(self, timeout_ms=1000, max_records=512):
        if self.assigned is None or self.invalid or max_records < 1:
            raise RuntimeError("Invalid poll or recovery required")
        deadline = time.monotonic() + timeout_ms / 1000
        self.invalid = True
        while True:
            rows = self.client.eval(POLL, 3, self.ready, self.pending, self.ack,
                                    self.next_offset, min(max_records, self.batch_size))
            if rows or time.monotonic() >= deadline:
                break
            time.sleep(min(0.01, max(0, deadline - time.monotonic())))
        records = []
        for i, raw in enumerate(rows, self.next_offset):
            offset, sep, payload = raw.partition(b":")
            if not sep or offset != str(i).encode():
                raise ValueError("Noncontiguous delivery")
            records.append(Record(self.logical, i, payload))
        self.next_offset += len(records)
        self.max_unacked = max(self.max_unacked, self.next_offset - self.confirmed)
        self.polls += 1
        self.deliveries += len(records)
        self.invalid = False
        return {self.assigned: records} if records else {}

    def commit(self):
        if self.assigned is None or self.invalid:
            raise RuntimeError("Cannot ACK an unverified delivery")
        if self.client.eval(COMMIT, 2, self.ack, self.pending, self.next_offset) != self.next_offset:
            raise RuntimeError("Watermark not acknowledged")
        self.confirmed = self.next_offset
        self.commits += 1

    def seek(self, tp, offset):
        if self.position(tp) != self.confirmed or self.invalid:
            raise RuntimeError("Cannot seek during an outstanding delivery")
        if offset == self.confirmed:
            return
        if offset != 0 or self.replay_source is None or self.rebuild_s is not None:
            raise ValueError("Redis List needs the original frozen input for replay")
        start = time.perf_counter()
        staging = self.ready + ":replay"
        if self.client.exists(staging):
            raise RuntimeError("Previous replay remains incomplete")
        batch = []
        first = 0

        def stage():
            indices = list(range(first, first + len(batch)))
            hashes = self.client.hmget(self.digests, indices)
            if hashes != [sha256(payload).hexdigest().encode() for payload in batch]:
                raise ValueError("Frozen replay differs from acknowledged input")
            self.client.lpush(staging, *(str(i).encode() + b":" + v for i, v in zip(indices, batch)))

        for payload in self.replay_source():
            batch.append(payload)
            if len(batch) == 512:
                stage()
                first += len(batch)
                batch.clear()
        if batch:
            stage()
        if first + len(batch) != self.confirmed:
            raise ValueError("Incomplete frozen input")
        if self.client.eval(REWIND, 5, self.ack, self.end, self.ready, self.pending, staging, self.confirmed) != 1:
            raise RuntimeError("Redis replay not installed")
        self.confirmed = self.next_offset = 0
        self.rebuild_s = time.perf_counter() - start


class Producer:
    """Synchronous Redis receipt. W1 scheduled release delays must be reported."""
    def __init__(self, broker, logical, serializer):
        self.broker, self.logical, self.serializer = broker, logical, serializer
        self.offset = 0
        self.retries = 0
        self.payload_sha = sha256()

    def send(self, topic, value):
        if topic != self.logical:
            raise ValueError("Unexpected topic")
        payload = self.serializer(value)
        try:
            if self.broker.send(self.offset, payload) != 1:
                raise ValueError("Duplicate input on fresh trial")
        except (RedisTimeoutError, RedisConnectionError):
            # SEND returns zero only for a previously stored byte-identical offset.
            self.retries += 1
            if self.broker.send(self.offset, payload) not in (0, 1):
                raise ValueError("Unconfirmed Redis retry")
        self.payload_sha.update(payload + b"\n")
        receipt = SimpleNamespace(offset=self.offset)
        self.offset += 1
        return SimpleNamespace(get=lambda timeout: receipt)

    def flush(self, timeout):
        pass

    def close(self, timeout):
        self.broker.close()
