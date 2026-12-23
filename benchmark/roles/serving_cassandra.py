"""Single-node Cassandra projection store. Publication uses a conditional pointer."""
import re
import time

from wide_facts import INDEX


class CassandraStore:
    def __init__(self, keyspace, create=False):
        if not re.fullmatch("role_[0-9a-f]{32}", keyspace):
            raise ValueError("Expected private Cassandra keyspace")
        from cassandra.cluster import Cluster
        from cassandra.policies import WhiteListRoundRobinPolicy
        import socket
        address = socket.gethostbyname("serving-cassandra")
        for attempt in range(50):
            self.cluster = Cluster([address], protocol_version=4, connect_timeout=5,
                                   load_balancing_policy=WhiteListRoundRobinPolicy([address]))
            try:
                self.session = self.cluster.connect()
                break
            except Exception:
                self.cluster.shutdown()
                if attempt == 49:
                    raise
                time.sleep(3)
        db = self.session
        db.default_timeout = 60
        self.version = db.execute("SELECT release_version FROM system.local").one()[0]
        if create:
            db.execute(f"CREATE KEYSPACE {keyspace} WITH replication = "
                       "{'class':'SimpleStrategy','replication_factor':1} AND durable_writes=true")
        db.set_keyspace(keyspace)
        if create:
            db.execute("CREATE TABLE pointers (id text PRIMARY KEY, body text)")
            for name in ("facts", *INDEX):
                db.execute(f"CREATE TABLE {name} (generation text, bucket text, row_id text, body text, "
                           "PRIMARY KEY ((generation, bucket), row_id))")
        self.write_queries = {table: db.prepare(f"INSERT INTO {table} (generation,bucket,row_id,body) VALUES (?,?,?,?)")
                              for table in ("facts", *INDEX)}
        self.read_queries = {table: db.prepare(f"SELECT row_id,body FROM {table} WHERE generation=? AND bucket=?")
                             for table in ("facts", *INDEX)}
        self.insert = db.prepare("INSERT INTO pointers (id,body) VALUES (?,?) IF NOT EXISTS")
        self.update = db.prepare("UPDATE pointers SET body=? WHERE id=? IF body=?")
        self.fetch = db.prepare("SELECT body FROM pointers WHERE id=?")

    def close(self):
        self.cluster.shutdown()

    def cas(self, name, expected, body):
        if expected is None:
            answer = self.session.execute(self.insert, [name, body])
        else:
            answer = self.session.execute(self.update, [body, name, expected])
        return answer.was_applied

    def get(self, name):
        row = self.session.execute(self.fetch, [name]).one()
        return row[0] if row else None

    def write(self, table, generation, rows):
        from cassandra.concurrent import execute_concurrent_with_args
        pending = ((generation, pk, sk, value) for pk, sk, value in rows)
        responses = execute_concurrent_with_args(self.session, self.write_queries[table], pending,
                                                 concurrency=16, results_generator=True)
        count = 0
        for success, value in responses:
            if not success:
                raise value
            count += 1
        if count != len(rows):
            raise ValueError("Incomplete Cassandra writes")

    def read(self, table, generation, pk):
        return ((row[0], row[1]) for row in self.session.execute(self.read_queries[table], [generation, pk]))

    def count(self, table, generation):
        # A separate full audit scan, never counted as partition query latency.
        if table not in self.read_queries:
            raise ValueError("Unknown table")
        return sum(row[0] == generation for row in self.session.execute("SELECT generation FROM " + table))
