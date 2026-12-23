from collections import defaultdict, deque
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from legacy_list_control import legacy_profile, recovery_order


class ListFixture:
    def __init__(self):
        self.data = defaultdict(deque)
        self.acks = []

    def lpush(self, name, value):
        self.data[name].appendleft(value)

    def rpoplpush(self, source, target):
        if self.data[source]:
            raw = self.data[source].pop()
            self.lpush(target, raw)
            return raw

    def brpoplpush(self, source, target, timeout):
        return self.rpoplpush(source, target)

    def llen(self, name):
        return len(self.data[name])

    def hlen(self, name):
        return 0

    def eval(self, script, count, processing, attempts, raw, digest):
        self.data[processing].remove(raw)
        self.acks.append(raw)


class LegacyTests(unittest.TestCase):
    messages = ['Hà Nội'.encode(), b'two', b'three']

    def test_recovered_item_behind_new_arrivals_fails_fifo_even_when_counts_match(self):
        result = recovery_order(ListFixture(), self.messages)
        self.assertEqual(result['observed_order'], [1, 2, 0])
        self.assertTrue(result['all_messages_recovered'])
        self.assertFalse(result['strict_fifo_preserved'])

    def test_journal_error_leaves_delivery_pending_without_ack(self):
        client = ListFixture()
        state = Mock()
        state.ingest.side_effect = RuntimeError('journal error')
        with self.assertRaisesRegex(RuntimeError, 'journal error'):
            legacy_profile(client, self.messages, state, Mock())
        self.assertEqual(client.acks, [])
        self.assertEqual([list(v) for k, v in client.data.items() if k.endswith(':processing')],
                         [['Hà Nội']])

    def test_success_preserves_utf8_and_order(self):
        client = ListFixture()
        state = Mock()
        state.ingest.return_value = {'inserted': 1}
        result = legacy_profile(client, self.messages, state, Mock(return_value='checked'))
        self.assertEqual(result['journal_commits'], 3)
        self.assertEqual([call.args[0][0].value for call in state.ingest.call_args_list], self.messages)
        self.assertEqual([raw.encode() for raw in client.acks[:3]], self.messages)
