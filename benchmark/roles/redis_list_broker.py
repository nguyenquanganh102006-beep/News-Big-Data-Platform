"""P4 single-producer, single-consumer Redis List control for A2 raw bytes.

The producer assigns contiguous offsets from the frozen input order. The
consumer exclusively owns its private journal. ACK discards payloads, so a
rebuild requires replay from Bronze. Fingerprints only support retry checks.
"""
from dataclasses import dataclass
from hashlib import sha256
import re
import time


# One private hash slot. LPUSH newest, consume oldest from the right.
SEND = """
local current = tonumber(redis.call('GET', KEYS[1]) or '0')
local offset = tonumber(ARGV[1])
if offset < current then
  if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
    return redis.error_reply('offset payload conflict')
  end
  return 0
end
if offset ~= current then return redis.error_reply('producer offset gap') end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('LPUSH', KEYS[3], ARGV[1] .. ':' .. ARGV[3])
redis.call('INCR', KEYS[1])
return 1
"""

TAKE = """
if redis.call('LLEN', KEYS[2]) ~= 0 then
  return redis.error_reply('recover or commit outstanding delivery')
end
local batch = {}
for i=1,tonumber(ARGV[1]) do
  local row = redis.call('LMOVE', KEYS[1], KEYS[2], 'RIGHT', 'LEFT')
  if not row then break end
  batch[i] = row
end
return batch
"""

# Processing is [last, ..., first]. Restore last first, then first becomes
# the rightmost entry ahead of anything that arrived during the outage.
RECOVER = """
local n = redis.call('LLEN', KEYS[2])
if n > 512 then return redis.error_reply('invalid pending count') end
for i=1,n do redis.call('LMOVE', KEYS[2], KEYS[1], 'LEFT', 'RIGHT') end
return tonumber(redis.call('GET', KEYS[3]) or '0')
"""

ACK = """
local committed = tonumber(redis.call('GET', KEYS[1]) or '0')
local target = tonumber(ARGV[1])
local n = redis.call('LLEN', KEYS[2])
if committed == target and n == 0 then return target end
if n == 0 or n > 512 or target ~= committed + n then
  return redis.error_reply('delivery offset mismatch')
end
for i=1,n do
  local row = redis.call('LINDEX', KEYS[2], -i)
  if string.match(row, '^(%d+):') ~= tostring(committed+i-1) then
    return redis.error_reply('noncontiguous delivery')
  end
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('DEL', KEYS[2])
return target
"""


@dataclass(frozen=True)
class Record:
    topic: str
    offset: int
    value: bytes
    partition: int = 0


class ListBroker:
    def __init__(self, client, topic, batch_size):
        if not re.fullmatch(r'role-p4-[a-f0-9]{32}', topic):
            raise ValueError('Expected private trial topic')
        if type(batch_size) is not int or batch_size not in (1, 512):
            raise ValueError('Expected single or batch profile')
        self.client, self.topic, self.batch_size = client, topic, batch_size
        prefix = '{' + topic + '}:'
        self.end, self.digests, self.ready, self.pending, self.ack = (
            prefix + suffix for suffix in ('end', 'digests', 'ready', 'pending', 'ack'))
        self.next_offset = None
        self.outstanding = False

    def send(self, offset, value):
        if type(offset) is not int or not 0 <= offset < 2**53 or not isinstance(value, bytes):
            raise ValueError('Expected nonnegative exact offset and raw bytes')
        return self.client.eval(SEND, 3, self.end, self.digests, self.ready,
                                offset, sha256(value).hexdigest(), value)

    def recover(self):
        self.next_offset = self.client.eval(RECOVER, 3, self.ready, self.pending, self.ack)
        self.outstanding = False
        return self.next_offset

    def poll(self, timeout_ms=1000, max_records=512):
        if self.next_offset is None or self.outstanding:
            raise RuntimeError('Recover on startup or ACK the previous delivery')
        if type(max_records) is not int or max_records < 1:
            raise ValueError('Expected positive poll limit')
        deadline = time.monotonic() + timeout_ms / 1000
        while True:
            batch = self.client.eval(TAKE, 2, self.ready, self.pending, min(self.batch_size, max_records))
            if batch:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return {}
            time.sleep(min(.01, remaining))
        records = []
        self.outstanding = True
        for raw in batch:
            offset, separator, value = raw.partition(b':')
            if not separator or offset != str(self.next_offset + len(records)).encode():
                raise ValueError('Noncontiguous Redis delivery')
            records.append(Record(self.topic, int(offset), value))
        self.next_offset += len(records)
        return {(self.topic, 0): records}

    def commit(self):
        if self.next_offset is None:
            raise RuntimeError('Consumer has not recovered')
        if self.client.eval(ACK, 2, self.ack, self.pending, self.next_offset) != self.next_offset:
            raise RuntimeError('Redis ACK was not confirmed')
        self.outstanding = False

    def position(self, tp):
        if tp != (self.topic, 0):
            raise ValueError('Unexpected partition')
        return self.next_offset

    def committed(self, tp):
        self.position(tp)
        return int(self.client.get(self.ack) or 0)

    def end_offsets(self, partitions):
        return {tp: int(self.client.get(self.end) or 0) for tp in partitions
                if tp == (self.topic, 0)}

    def close(self):
        self.client.close()
