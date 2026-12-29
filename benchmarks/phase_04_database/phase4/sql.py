"""DuckDB embedded and PostgreSQL pooled relational repositories."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
from .model import TABLES, encode, micros

DDL = """
CREATE TABLE IF NOT EXISTS events(
 id VARCHAR PRIMARY KEY, anchor VARCHAR NOT NULL UNIQUE, province VARCHAR,
 ts BIGINT NOT NULL, payload JSON NOT NULL);
CREATE TABLE IF NOT EXISTS articles(
 id VARCHAR PRIMARY KEY, parent VARCHAR REFERENCES events(id) DEFERRABLE INITIALLY DEFERRED,
 ts BIGINT NOT NULL, payload JSON NOT NULL);
CREATE TABLE IF NOT EXISTS revisions(id VARCHAR PRIMARY KEY, payload JSON NOT NULL);
CREATE INDEX IF NOT EXISTS location_time ON events(province,ts,id);
CREATE INDEX IF NOT EXISTS by_time ON events(ts);
CREATE INDEX IF NOT EXISTS by_parent ON articles(parent,ts,id);
"""
COLUMNS = dict(events="id,anchor,province,ts,payload", articles="id,parent,ts,payload", revisions="id,payload")


def values(table,key,row):
    if table=="events":
        return key,row["anchor_article_key"],row["province"],micros(row["anchor_published_at"]),encode(row)
    if table=="articles":
        return key,row["event"],micros(row["published_at"]),encode(row)
    return key,encode(row)


class SQL:
    def __init__(self,engine,name):
        if not re.fullmatch("p4_[a-z0-9_]+",name):
            raise ValueError(name)
        self.pg = engine=="postgres"
        if self.pg:
            from psycopg_pool import ConnectionPool
            self.pool = ConnectionPool(os.environ["PHASE4_POSTGRES_DSN"],min_size=1,max_size=12,
                kwargs={"prepare_threshold":2,"options":"-c search_path="+name})
            with self.pool.connection() as conn:
                conn.execute("CREATE SCHEMA IF NOT EXISTS "+name)
                self.version = conn.execute("SHOW server_version").fetchone()[0]
                if conn.execute("SHOW synchronous_commit").fetchone()[0]!="on":
                    raise ValueError("durability requires synchronous_commit")
        else:
            import duckdb
            self.path = Path(os.environ["PHASE4_DB_DIR"])/(name+".duckdb")
            self.db = duckdb.connect(str(self.path),config={"threads":2})
            self.version = duckdb.__version__

    @contextmanager
    def transaction(self):
        if self.pg:
            with self.pool.connection() as conn:
                yield conn
        else:
            conn = self.db.cursor()
            try:
                conn.execute("BEGIN")
                yield conn
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def initialize(self):
        with self.transaction() as c:
            sql = DDL.replace(" JSON "," JSONB ") if self.pg else DDL.replace(
                " REFERENCES events(id) DEFERRABLE INITIALLY DEFERRED","")
            for q in sql.strip(";\n").split(";"):
                c.execute(q)

    def reset(self):
        with self.transaction() as c:
            for t in ("articles","events","revisions"):
                c.execute("DELETE FROM "+t)
        if not self.pg:
            self.db.execute("CHECKPOINT")

    def write(self,delta,*,interrupt=False):
        marker = "%s" if self.pg else "?"
        with self.transaction() as conn:
            cur = conn.cursor() if self.pg else conn
            for t in ("articles","events","revisions"):
                gone = [(k,) for k,v in delta[t].items() if v is None]
                if gone:
                    cur.executemany(f"DELETE FROM {t} WHERE id={marker}",gone)
            for t in TABLES:
                rows = [values(t,k,v) for k,v in delta[t].items() if v is not None]
                if not rows:
                    continue
                columns = COLUMNS[t].split(",")
                if self.pg or len(rows)<16:
                    marks = ",".join([marker]*len(columns))
                    update = ",".join(f"{k}=excluded.{k}" for k in columns[1:])
                    sql = f"INSERT INTO {t} VALUES ({marks}) ON CONFLICT(id) DO UPDATE SET {update}"
                    if len(rows)==1:
                        cur.execute(sql,rows[0])
                    else:
                        cur.executemany(sql,rows)
                else:
                    import pyarrow as pa
                    cur.register("incoming",pa.table(dict(zip(columns,zip(*rows)))))
                    update = ",".join(f"{k}=excluded.{k}" for k in columns[1:])
                    cur.execute(f"INSERT INTO {t} SELECT * FROM incoming ON CONFLICT(id) DO UPDATE SET {update}")
                    cur.unregister("incoming")
                if interrupt=="interrupted_batch" and t=="events":
                    os._exit(71)
            if interrupt:
                os._exit(71)

    def read(self,sql,args=()):
        with self.transaction() as c:
            return c.execute(sql.replace("?","%s") if self.pg else sql,args).fetchall()

    def documents(self,sql,args):
        return [json.loads(r[0]) for r in self.read(sql,args)]

    def catalog(self,province,low,high):
        clause = "" if province is ... else "province IS NULL AND " if province is None else "province=? AND "
        args = [] if province is ... or province is None else [province]
        return self.documents("SELECT CAST(payload AS VARCHAR) FROM events WHERE "+clause+
                              "ts BETWEEN ? AND ? ORDER BY ts,id",[*args,low,high])

    def members(self,ids,low,high):
        marks = ",".join("?" for i in ids)
        return self.documents(f"SELECT CAST(payload AS VARCHAR) FROM articles WHERE parent IN ({marks}) "
                              "AND ts BETWEEN ? AND ? ORDER BY id",[*ids,low,high])

    def article_fingerprint(self,key):
        return self.read("SELECT payload->>'input_fingerprint' FROM articles WHERE id=?",[key])[0][0]

    def details(self,eid):
        return self.documents("SELECT CAST(payload AS VARCHAR) FROM events WHERE id=?",[eid])

    def summary(self,low,high):
        return self.read("SELECT province,count(*) FROM events WHERE ts BETWEEN ? AND ? GROUP BY province",[low,high])

    def export(self):
        return {t:{k:json.loads(v) for k,v in self.read("SELECT id,CAST(payload AS VARCHAR) FROM "+t)} for t in TABLES}

    def explain(self,province,lo,hi):
        if self.pg and province is None:
            return self.read("EXPLAIN (ANALYZE,BUFFERS) SELECT payload FROM events WHERE province IS NULL "
                             "AND ts BETWEEN ? AND ? ORDER BY ts,id",[lo,hi])
        if self.pg:
            return self.read("EXPLAIN (ANALYZE,BUFFERS) SELECT payload FROM events WHERE province=? "
                             "AND ts BETWEEN ? AND ? ORDER BY ts,id",[province,lo,hi])

    def size(self):
        if self.pg:
            return [int(x) for x in self.read("""SELECT sum(pg_total_relation_size(oid)),sum(pg_indexes_size(oid))
                FROM pg_class WHERE relnamespace=current_schema()::regnamespace AND relkind='r'""")[0]]
        return sum(f.stat().st_size for f in (self.path,Path(str(self.path)+".wal")) if f.exists()),None

    def close(self):
        if self.pg:
            self.pool.close()
        else:
            self.db.close()
