"""Private PostgreSQL backend for the normalized SQL concurrency workload.

Each trial imports into a new schema. It is not a production Gold writer.
The small SQL compatibility wrapper accepts the benchmark's fixed templates,
not arbitrary SQL supplied by a user.
"""
import re
import time

import duckdb

from query_pack import DDL
from serving_snapshot import encode_cell, row_digest

TABLES = ('events', 'articles', 'event_articles', 'match_reviews', 'generation')
# DuckDB orders UTF-8 strings by bytes by default. Pin the private columns
# instead of inheriting the server locale or sorting results client-side.
POSTGRES_DDL = re.sub(r'\bVARCHAR\b', 'VARCHAR COLLATE "C"', DDL)


class Connection:
    def __init__(self, raw):
        self.raw = raw

    def execute(self, statement, parameters=None):
        # Pin one snapshot for all queries in a reader transaction. PostgreSQL
        # READ COMMITTED would allow successive queries to see different commits.
        if statement == 'BEGIN':
            statement = 'BEGIN ISOLATION LEVEL REPEATABLE READ'
        return self.raw.execute(statement.replace('?', '%s'), parameters)

    def __enter__(self):
        return self

    def __exit__(self, kind, error, traceback):
        try:
            if kind is not None:
                self.raw.rollback()
        finally:
            self.raw.close()


class Backend:
    def __init__(self, schema):
        if not re.fullmatch(r'role_w6_[0-9a-f]{32}', schema):
            raise ValueError('Only fresh private W6 schemas are allowed')
        self.schema = schema

    def raw(self):
        import psycopg
        connection = psycopg.connect(host='serving-postgres', dbname='role_serving',
            user='role_serving', password='role_benchmark_local_only',
            autocommit=True, connect_timeout=15, application_name='role_w6_query',
            options='-c statement_timeout=120000 -c lock_timeout=5000')
        connection.execute("SET TimeZone='UTC'")
        return connection

    def connect(self):
        connection = self.raw()
        try:
            connection.execute('SET search_path TO ' + self.schema)
        except BaseException:
            connection.close()
            raise
        return Connection(connection)

    def setup(self, source):
        payloads = []
        with duckdb.connect(str(source), read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            for name in TABLES:
                columns = [{'name': item[0], 'sql_type': item[1]}
                           for item in db.execute('DESCRIBE ' + name).fetchall()]
                rows = db.execute('SELECT * FROM ' + name).fetchall()
                encoded = [[encode_cell(cell, column['sql_type'])
                    for cell, column in zip(row, columns)] for row in rows]
                payloads.append((name, columns, rows, row_digest(columns, encoded)))

        def verify(connection):
            for name, columns, rows, expected in payloads:
                actual = connection.execute('SELECT * FROM ' + name).fetchall()
                encoded = [[encode_cell(cell, column['sql_type'])
                    for cell, column in zip(row, columns)] for row in actual]
                if len(actual) != len(rows) or row_digest(columns, encoded) != expected:
                    raise ValueError('PostgreSQL normalized facts differ: ' + name)

        started = time.perf_counter()
        with self.raw() as connection:
            runtime = {name: connection.execute('SHOW ' + name).fetchone()[0]
                       for name in ('server_version_num', 'fsync', 'full_page_writes')}
            assert int(runtime['server_version_num']) == 160006
            assert runtime['fsync'] == runtime['full_page_writes'] == 'on'
            with connection.transaction():
                connection.execute('CREATE SCHEMA ' + self.schema)
                connection.execute('SET LOCAL search_path TO ' + self.schema)
                connection.execute(POSTGRES_DDL)
                for name, columns, rows, _ in payloads:
                    if name == 'generation':
                        connection.execute('DELETE FROM generation')
                    with connection.cursor() as cursor:
                        statement = 'INSERT INTO ' + name + ' VALUES (' + ','.join('%s' for _ in columns) + ')'
                        for offset in range(0, len(rows), 1000):
                            cursor.executemany(statement, rows[offset:offset + 1000])
                verify(connection)
        imported = time.perf_counter() - started
        # A new session must see every committed typed fact.
        with self.connect() as reader:
            verify(reader)
        return {'schema': self.schema, 'rows': {name: len(rows) for name, _, rows, _ in payloads},
            'runtime': runtime,
            'import_seconds_including_precommit_validation': imported,
            'separate_reader_verified': True,
            'scope': 'Normalized dashboard query facts only; no full Gold writer or backend selection claim'}
