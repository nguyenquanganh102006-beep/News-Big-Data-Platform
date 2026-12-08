from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from query_postgres import Backend, Connection


class RawSession:
    def __init__(self):
        self.calls=[]
        self.closed=False
        self.rolled_back=False

    def execute(self,statement,parameters):
        self.calls.append((statement,parameters))
        return self

    def close(self):self.closed=True
    def rollback(self):self.rolled_back=True


class PostgresQueryContract(unittest.TestCase):
    def test_reader_transaction_pins_snapshot_and_binds_values(self):
        raw=RawSession()
        value="A question? ' Tiếng Việt"
        with Connection(raw) as connection:
            connection.execute('BEGIN')
            connection.execute('SELECT title FROM articles WHERE article_key=?',[value])
            connection.execute('COMMIT')
        self.assertEqual(raw.calls,[('BEGIN ISOLATION LEVEL REPEATABLE READ',None),
            ('SELECT title FROM articles WHERE article_key=%s',[value]),('COMMIT',None)])
        self.assertTrue(raw.closed)

    def test_failure_rolls_back_and_closes_own_connection(self):
        raw=RawSession()
        with self.assertRaises(RuntimeError):
            with Connection(raw):raise RuntimeError('synthetic reader error')
        self.assertTrue(raw.rolled_back and raw.closed)

    def test_only_private_generated_schemas_are_accepted(self):
        Backend('role_w6_'+'a'*32)
        for value in ('public','role_w6_a; DROP SCHEMA public','role_w6_'+'a'*31):
            with self.assertRaises(ValueError):Backend(value)
