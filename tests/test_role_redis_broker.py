from pathlib import Path
import json
import multiprocessing
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'benchmark/roles'))
from redis_list_broker import ListBroker, TAKE


def exit_with_fixture(topic, journal, phase, evidence, payload):
    # Only Redis is simulated. The child owns a real DuckDB file and exits
    # abruptly without flushing or closing the State object.
    from redis_broker_probe import crash_consumer
    with patch('redis_broker_probe.connect') as connect:
        connect.return_value.eval.side_effect = [0, [b'0:' + payload]]
        crash_consumer(topic, 1, journal, phase, evidence)


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.broker = ListBroker(self.client, 'role-p4-' + 'a' * 32, 512)
        self.tp = (self.broker.topic, 0)

    def test_retry_lost_ack_keeps_original_delivery_and_exact_bytes(self):
        self.client.eval.side_effect = [7, [b'7:a:b\r\n', b'8:\x00'], TimeoutError(), 9]
        self.assertEqual(self.broker.recover(), 7)
        rows = self.broker.poll(timeout_ms=0)[self.tp]
        self.assertEqual([(r.offset, r.value) for r in rows], [(7, b'a:b\r\n'), (8, b'\x00')])
        with self.assertRaises(TimeoutError):
            self.broker.commit()
        with self.assertRaises(RuntimeError):
            self.broker.poll()
        self.broker.commit()
        self.assertEqual(self.broker.position(self.tp), 9)

    def test_invalid_batch_cannot_advance_ack(self):
        self.client.eval.side_effect = [0, [b'0:x', b'2:y']]
        self.broker.recover()
        with self.assertRaises(ValueError):
            self.broker.poll()
        self.assertEqual(self.broker.position(self.tp), 0)
        with self.assertRaises(RuntimeError):
            self.broker.poll()

    def test_single_profile_never_requests_a_batch(self):
        broker = ListBroker(self.client, self.broker.topic, 1)
        self.client.eval.side_effect = [0, []]
        broker.recover()
        self.assertEqual(broker.poll(timeout_ms=0, max_records=512), {})
        self.client.eval.assert_called_with(TAKE, 2, broker.ready, broker.pending, 1)

    def test_private_scope_and_binary_input(self):
        with self.assertRaises(ValueError):
            ListBroker(self.client, 'production', 1)
        for offset, value in [(-1, b'x'), (True, b'x'), (0, 'decoded')]:
            with self.assertRaises(ValueError):
                self.broker.send(offset, value)
        self.client.eval.assert_not_called()

    def test_timeout_without_confirmed_delivery_must_not_count_as_retry_success(self):
        import redis
        from redis_broker_probe import producer_timeout
        self.client.get.return_value = b'0'
        with patch('redis_broker_probe.redis.Connection') as connection:
            socket = connection.return_value
            socket.read_response.side_effect = redis.exceptions.TimeoutError('timeout')
            with self.assertRaisesRegex(AssertionError, 'independent evidence'):
                producer_timeout(self.broker, b'in-flight')
            socket.disconnect.assert_called_once()
            self.client.eval.assert_not_called()

    def test_suppressed_reply_retries_only_identical_payload(self):
        import redis
        from redis_broker_probe import producer_timeout
        self.client.get.return_value = b'1'
        self.client.llen.return_value = 1
        self.client.lindex.return_value = b'0:body'
        self.client.eval.return_value = 0
        with patch('redis_broker_probe.redis.Connection') as connection:
            socket = connection.return_value
            socket.read_response.side_effect = redis.exceptions.TimeoutError('lost reply')
            result = producer_timeout(self.broker, b'body')
            self.assertEqual(result['queued_after_retry'], 1)
            self.assertEqual(socket.send_command.call_args_list[0].args, ('CLIENT', 'REPLY', 'SKIP'))
            self.assertEqual(socket.send_command.call_args_list[1].args, ('EVAL', *self.client.eval.call_args.args))
            socket.disconnect.assert_called_once()
            self.client.llen.side_effect = [1, 2]
            with self.assertRaisesRegex(AssertionError, 'idempotent'):
                producer_timeout(self.broker, b'body')

    def test_journal_comparison_rejects_reorder_and_detects_changed_normalization(self):
        import duckdb
        import hashlib
        from redis_broker_probe import journal_signature
        messages = [b'first', b'second']
        with duckdb.connect() as db:
            db.execute('''CREATE TABLE kafka_messages(topic VARCHAR, partition_id INT, offset_id INT,
                          message_fingerprint VARCHAR, status VARCHAR, article_key VARCHAR, error VARCHAR)''')
            db.execute('''CREATE TABLE raw_articles(article_key VARCHAR, payload VARCHAR,
                          fingerprint VARCHAR, bronze_reference VARCHAR)''')
            for i, raw in enumerate(messages):
                db.execute("INSERT INTO kafka_messages VALUES ('trial',0,?,?,'inserted',?,NULL)",
                           [i, hashlib.sha256(raw).hexdigest(), str(i)])
                db.execute("INSERT INTO raw_articles VALUES (?, '{}', 'sha', 'source')", [str(i)])
            initial = journal_signature(db, 'trial', messages)
            with self.assertRaises(ValueError):
                journal_signature(db, 'trial', messages[::-1])
            db.execute("UPDATE kafka_messages SET topic='other'")
            self.assertEqual(initial, journal_signature(db, 'other', messages))
            db.execute("UPDATE raw_articles SET payload='changed' WHERE article_key='1'")
            self.assertNotEqual(initial, journal_signature(db, 'other', messages))
            db.execute("DELETE FROM raw_articles WHERE article_key='1'")
            with self.assertRaises(ValueError):
                journal_signature(db, 'other', messages)

    def test_real_journal_reopens_after_abrupt_child_exit(self):
        from a2.state import State
        from streaming.message import SOURCES
        from redis_list_broker import Record
        payload = json.dumps(dict(bronze_reference='fixture', article=dict(
            source=sorted(SOURCES)[0], title='Road crash', description='Road crash report',
            pub_date='2026-12-01T00:00:00+00:00', link='https://example.org/article'))).encode()
        with tempfile.TemporaryDirectory() as tmp:
            journal = Path(tmp) / 'state.duckdb'
            for phase, expected in [('before_journal', 0), ('after_journal', 1)]:
                marker = Path(tmp) / (phase + '.json')
                child = multiprocessing.get_context('spawn').Process(
                    target=exit_with_fixture, args=(self.broker.topic, journal, phase, marker, payload))
                child.start()
                child.join()
                self.assertEqual(child.exitcode, 75)
                proof = json.loads(marker.read_text())
                self.assertEqual((proof['phase'], proof['pid']), (phase, child.pid))
                state = State(journal)
                try:
                    self.assertEqual(state.counts(), dict(articles=expected, messages=expected, quarantined=0))
                    if expected:
                        replay = state.ingest([Record(self.broker.topic, 0, payload)])
                        self.assertEqual(replay['replayed'], 1)
                        self.assertEqual(state.counts()['articles'], 1)
                finally:
                    state.close()
