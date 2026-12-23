import json
from pathlib import Path
import socket
import sys
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from query_cache import MAX_ITEM, Memcached, RedisCache, ProtocolError, cached, key


class Memory:
    def __init__(self):
        self.values = {}

    def get(self, name):
        return self.values.get(name)

    def set(self, name, value, ttl):
        self.values[name] = value


class CacheTests(unittest.TestCase):
    namespace = 'role:p5:' + 'a' * 32
    old = '1' * 64
    new = '2' * 64

    def test_exact_json_null_unicode_and_large_integer_survive_hit(self):
        client = Memory()
        expected = [[None, 0, 2**62+1, 'Hà Nội\u2029x\r\nEND\r\n', '']]
        self.assertEqual(cached(client, self.namespace, self.old, ['q', None], lambda: expected), (expected, 'miss'))
        def forbidden():
            self.fail('Hit must not recompute SQL')
        self.assertEqual(cached(client, self.namespace, self.old, ['q', None], forbidden), (expected, 'hit'))
        self.assertNotEqual(key(self.namespace, self.old, ['q', None]), key(self.namespace, self.old, ['q', '']))

    def test_delayed_old_fill_cannot_poison_new_generation(self):
        client = Memory()
        ready = threading.Event()
        release = threading.Event()
        failures = []
        def old_compute():
            ready.set()
            if not release.wait(5):
                raise TimeoutError('Test did not release old fill')
            return [['old']]
        def fill_old():
            try:
                self.assertEqual(cached(client, self.namespace, self.old, 'q', old_compute), ([['old']], 'miss'))
            except BaseException as error:
                failures.append(error)
        thread = threading.Thread(target=fill_old)
        thread.start()
        try:
            self.assertTrue(ready.wait(5))
            self.assertEqual(cached(client, self.namespace, self.new, 'q', lambda: [['new']]), ([['new']], 'miss'))
        finally:
            release.set()
            thread.join(5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(failures, [])
        self.assertEqual(cached(client, self.namespace, self.new, 'q', lambda: self.fail()), ([['new']], 'hit'))

    def test_corruption_and_wrong_generation_fail_gate(self):
        client = Memory()
        name = key(self.namespace, self.old, 'q')
        cached(client, self.namespace, self.old, 'q', lambda: [[None]])
        pristine = client.values[name]
        for field, replacement in [('answer', [[0]]), ('generation', self.new), ('query_key', 'wrong')]:
            value = json.loads(pristine)
            value[field] = replacement
            client.values[name] = json.dumps(value).encode()
            with self.assertRaises(ValueError):
                cached(client, self.namespace, self.old, 'q', lambda: self.fail())

    def test_eviction_and_connection_failure_fall_back_without_zero_fill(self):
        client = Memory()
        expected = [[None, 2**62+1]]
        cached(client, self.namespace, self.old, 'q', lambda: expected)
        client.values.clear()
        self.assertEqual(cached(client, self.namespace, self.old, 'q', lambda: expected), (expected, 'miss'))
        class Offline(Memory):
            def get(self, name):
                raise ConnectionRefusedError()
        self.assertEqual(cached(Offline(), self.namespace, self.old, 'q', lambda: expected), (expected, 'unavailable'))
        class BadFill(Memory):
            def set(self, *args):
                raise ConnectionResetError()
        self.assertEqual(cached(BadFill(), self.namespace, self.old, 'q', lambda: expected), (expected, 'fill_unavailable'))

    def test_oversize_is_bypassed_without_truncation(self):
        expected = [['x' * MAX_ITEM]]
        client = Memory()
        self.assertEqual(cached(client, self.namespace, self.old, 'q', lambda: expected), (expected, 'oversize_bypass'))
        self.assertEqual(client.values, {})

    def test_key_and_ttl_cannot_escape_protocol_or_private_namespace(self):
        client = Memcached()
        for name in ['x', 'role:p5:x\r\nflush_all', 'role:p5:' + 'x' * 250]:
            with self.assertRaises(ValueError):
                client.get(name)
        for ttl in [0, -1, True, 2_592_001]:
            with self.assertRaises(ValueError):
                client.set(key(self.namespace, self.old, 'q'), b'x', ttl)
        with self.assertRaises(ValueError):
            key('production', self.old, 'q')
        with self.assertRaises(ValueError):
            key(self.namespace, 'mutable-current', 'q')

    def test_wire_reads_payload_by_byte_count_and_rejects_truncation(self):
        name = key(self.namespace, self.old, 'q')
        payload = 'Hà Nội\r\nEND\r\n\u2029'.encode()
        for response, expected in [
            (b'VALUE ' + name.encode() + b' 0 ' + str(len(payload)).encode() + b'\r\n' + payload + b'\r\nEND\r\n', payload),
            (b'END\r\n', None),
            (b'VALUE wrong 0 1\r\nx\r\nEND\r\n', ProtocolError),
            (b'VALUE ' + name.encode() + b' 0 100\r\nshort', ProtocolError),
            (b'VALUE ' + name.encode() + b' 0 1\r\nx\r\nBAD\r\n', ProtocolError),
        ]:
            client_side, server_side = socket.socketpair()
            client_side.settimeout(2)
            def server():
                with server_side:
                    server_side.recv(1024)
                    server_side.sendall(response)
            worker = threading.Thread(target=server)
            worker.start()
            client = Memcached()
            client._connect = lambda: client_side
            try:
                if expected is ProtocolError:
                    with self.assertRaises(ProtocolError):
                        client.get(name)
                else:
                    self.assertEqual(client.get(name), expected)
            finally:
                worker.join(3)
                self.assertFalse(worker.is_alive())

    def test_redis_adapter_preserves_bytes_and_sets_expiry_atomically(self):
        from unittest.mock import Mock
        client = RedisCache.__new__(RedisCache)
        client.client = Mock()
        client.client.set.return_value = True
        client.client.get.return_value = b'\x00\r\nEND\r\n'
        name = key(self.namespace, self.old, 'q')
        payload = client.get(name)
        client.set(name, payload, ttl=31)
        client.client.set.assert_called_once_with(name, payload, ex=31)
        self.assertEqual(payload, b'\x00\r\nEND\r\n')
        client.client.delete.return_value = 1
        self.assertTrue(client.delete(name))
        client.client.delete.return_value = 0
        self.assertFalse(client.delete(name))
        client.client.set.return_value = None
        with self.assertRaises(ValueError):
            client.set(name, payload)
        client.client.get.return_value = 'decoded and unsafe'
        with self.assertRaises(ValueError):
            client.get(name)

    def test_redis_connection_errors_recompute_but_server_errors_fail_gate(self):
        from unittest.mock import Mock
        from redis.exceptions import ConnectionError, TimeoutError, ResponseError
        client = RedisCache.__new__(RedisCache)
        client.client = Mock()
        for error in [ConnectionError('offline'), TimeoutError('timeout')]:
            client.client.get.side_effect = error
            self.assertEqual(cached(client, self.namespace, self.old, 'q', lambda: [[None]]),
                             ([[None]], 'unavailable'))
        client.client.get.side_effect = ResponseError('WRONGTYPE')
        with self.assertRaises(ResponseError):
            cached(client, self.namespace, self.old, 'q', lambda: self.fail())

    def test_redis_native_config_parser_string_and_byte_forms_are_supported(self):
        from unittest.mock import Mock
        from redis._parsers.helpers import parse_config_get
        client = RedisCache.__new__(RedisCache)
        client.client = Mock()
        expected = {'appendonly': 'no', 'save': '', 'maxmemory': '536870912', 'maxmemory-policy': 'allkeys-lru'}
        raw = [item.encode() for pair in expected.items() for item in pair]
        for packet in [parse_config_get(raw), {name.encode(): value.encode() for name, value in expected.items()}]:
            client.client.config_get.return_value = packet
            self.assertEqual(client.configuration(), expected)


if __name__ == '__main__':
    unittest.main()
