"""Generation-keyed query cache control; Memcached is never authoritative.

The caller supplies the identity of the immutable Gold generation it opened.
Old in-flight fills cannot replace a new generation's answer. This module does
not claim that a mutable database and a separately read version are atomic.
Protocol reference: https://docs.memcached.org/protocols/basic/
"""
import hashlib
import json
import re
import socket

from serving_snapshot import canonical


MAX_ITEM = 900_000


class ProtocolError(ValueError):
    pass


class RedisCache:
    """Private disposable Redis cache, separate from the durable P3 service.

    redis-py keeps a connection pool. This is a functional adapter, not a claim
    that its protocol/connection overhead equals the basic-text control.
    """
    def __init__(self):
        import redis
        self.client = redis.Redis(host='serving-query-redis', port=6379,
                                  decode_responses=False, socket_timeout=10,
                                  socket_connect_timeout=10)

    def _call(self, method, *args, **kwargs):
        from redis.exceptions import ConnectionError, TimeoutError
        try:
            return getattr(self.client, method)(*args, **kwargs)
        except (ConnectionError, TimeoutError) as error:
            raise OSError('Private Redis cache is unavailable') from error

    def get(self, name):
        Memcached._key(name)
        value = self._call('get', name)
        if value is not None and (not isinstance(value, bytes) or len(value) > MAX_ITEM):
            raise ValueError('Invalid Redis cache item')
        return value

    def set(self, name, value, ttl=60):
        Memcached._key(name)
        if not isinstance(value, bytes) or len(value) > MAX_ITEM:
            raise ValueError('Expected bounded bytes payload')
        if type(ttl) is not int or not 1 <= ttl <= 2_592_000:
            raise ValueError('Expected bounded relative TTL')
        if self._call('set', name, value, ex=ttl) is not True:
            raise ValueError('Redis cache did not acknowledge storage')

    def delete(self, name):
        Memcached._key(name)
        result = self._call('delete', name)
        if type(result) is not int or result not in (0, 1):
            raise ValueError('Unexpected Redis delete response')
        return result == 1

    def version(self):
        return self._call('info', 'server')['redis_version']

    def configuration(self):
        values = self._call('config_get', 'appendonly', 'save', 'maxmemory', 'maxmemory-policy')
        # redis-py's CONFIG GET parser decodes strings even when ordinary GET
        # uses decode_responses=False. Accept both representations explicitly.
        def text(value):
            if isinstance(value, bytes):
                return value.decode('ascii')
            if not isinstance(value, str):
                raise ValueError('Unexpected Redis configuration value')
            return value
        return {text(name): text(value) for name, value in values.items()}


def key(namespace, generation, query_identity):
    if not re.fullmatch(r'role:p5:[0-9a-f]{32}', namespace):
        raise ValueError('Expected private cache namespace')
    if not re.fullmatch(r'[0-9a-f]{64}', generation):
        raise ValueError('Expected immutable generation SHA256')
    query_hash = hashlib.sha256(canonical(query_identity).encode('utf-8')).hexdigest()
    return namespace + ':' + generation + ':' + query_hash


class Memcached:
    """Bounded basic-text client, one acknowledged TCP request per connection.

    Explicit connection overhead is included in any reported diagnostic time.
    No noreply, flush_all, global deletion, discovery, or external endpoints.
    """
    def __init__(self):
        self.address = ('serving-memcached', 11211)

    def _connect(self):
        return socket.create_connection(self.address, timeout=10)

    @staticmethod
    def _key(value):
        raw = value.encode('ascii')
        if not raw or len(raw) > 250 or any(byte <= 32 or byte == 127 for byte in raw):
            raise ValueError('Invalid Memcached key')
        if not value.startswith('role:p5:'):
            raise ValueError('Only private benchmark keys are allowed')
        return raw

    @staticmethod
    def _line(stream):
        value = stream.readline(1025)
        if len(value) > 1024 or not value.endswith(b'\r\n'):
            raise ProtocolError('Missing or oversized protocol line')
        return value[:-2]

    def get(self, name):
        raw_key = self._key(name)
        with self._connect() as connection, connection.makefile('rb') as stream:
            connection.sendall(b'get ' + raw_key + b'\r\n')
            header = self._line(stream)
            if header == b'END':
                return None
            fields = header.split(b' ')
            if len(fields) != 4 or fields[:3] != [b'VALUE', raw_key, b'0']:
                raise ProtocolError('Unexpected Memcached get response')
            try:
                length = int(fields[3])
            except ValueError as error:
                raise ProtocolError('Invalid value length') from error
            if not 0 <= length <= MAX_ITEM:
                raise ProtocolError('Cache item exceeds control limit')
            value = stream.read(length)
            if len(value) != length or stream.read(2) != b'\r\n' or self._line(stream) != b'END':
                raise ProtocolError('Truncated or extra cache response')
            return value

    def set(self, name, value, ttl=60):
        raw_key = self._key(name)
        if not isinstance(value, bytes) or len(value) > MAX_ITEM:
            raise ValueError('Expected bounded bytes payload')
        if type(ttl) is not int or not 1 <= ttl <= 2_592_000:
            raise ValueError('Only relative TTLs from 1 second to 30 days')
        with self._connect() as connection, connection.makefile('rb') as stream:
            command = b'set ' + raw_key + b' 0 ' + str(ttl).encode() + b' ' + str(len(value)).encode()
            connection.sendall(command + b'\r\n' + value + b'\r\n')
            if self._line(stream) != b'STORED':
                raise ProtocolError('Memcached did not acknowledge storage')

    def delete(self, name):
        raw_key = self._key(name)
        with self._connect() as connection, connection.makefile('rb') as stream:
            connection.sendall(b'delete ' + raw_key + b'\r\n')
            response = self._line(stream)
            if response not in (b'DELETED', b'NOT_FOUND'):
                raise ProtocolError('Unexpected delete response')
            return response == b'DELETED'

    def version(self):
        with self._connect() as connection, connection.makefile('rb') as stream:
            connection.sendall(b'version\r\n')
            reply = self._line(stream)
            if not reply.startswith(b'VERSION '):
                raise ProtocolError('Unexpected version response')
            return reply[8:].decode('ascii')


def cached(client, namespace, generation, query_identity, compute, ttl=60):
    """Return (JSON-compatible exact answer, outcome), failing closed on corruption.

    A connection failure or eviction merely recomputes. Wrong-generation or
    corrupted contents fail the functional gate rather than hide bad caching.
    Large answers bypass caching without truncation.
    """
    name = key(namespace, generation, query_identity)
    try:
        raw = client.get(name)
    except OSError:
        return compute(), 'unavailable'
    if raw is not None:
        packet = json.loads(raw)
        answer = packet['answer']
        checksum = hashlib.sha256(canonical(answer).encode('utf-8')).hexdigest()
        if (packet['generation'] != generation or packet['query_key'] != name
                or packet['answer_sha256'] != checksum):
            raise ValueError('Cached query provenance or answer differs')
        return answer, 'hit'
    answer = compute()
    packet = {'generation': generation, 'query_key': name, 'answer': answer,
              'answer_sha256': hashlib.sha256(canonical(answer).encode('utf-8')).hexdigest()}
    raw = canonical(packet).encode('utf-8')
    if len(raw) > MAX_ITEM:
        return answer, 'oversize_bypass'
    try:
        client.set(name, raw, ttl)
    except OSError:
        return answer, 'fill_unavailable'
    return answer, 'miss'
