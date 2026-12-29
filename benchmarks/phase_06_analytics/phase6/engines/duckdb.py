import os
from pathlib import Path
from tempfile import TemporaryDirectory
import polars as pl

from .sql import SQL
from phase6.synchronization.changes import key
from contextlib import contextmanager


class DuckDB(SQL):
    concurrent_writes = True

    def initialize(self):
        import duckdb
        self.version=duckdb.__version__
        root=Path(os.environ.get("PHASE6_TMP","data_artifacts/phase6/tmp"))
        root.mkdir(parents=True,exist_ok=True)
        self._tmp=TemporaryDirectory(dir=root)
        path=Path(self._tmp.name)/"bench.duckdb"
        self.db=duckdb.connect(str(path),config={
            "threads":int(os.environ.get("POLARS_MAX_THREADS","1")),
            "memory_limit":os.environ.get("PHASE6_DUCK_MEMORY","384MiB"),
            "preserve_insertion_order":False})
        self.db.execute("SET TimeZone='UTC'")

    def _table(self,snap,name):
        return f'{snap.key}."{name}"'

    def _contains(self,key):
        return f'contains("{key}", ?)'

    def _load(self,snap,frames):
        with self.db.cursor() as c:
            c.execute(f"CREATE SCHEMA {snap.key}")
            for name,frame in frames.items():
                c.register("input_frame",frame.to_arrow())
                table = self._table(snap,name)
                pk = key(name)
                order = "first_published_at, country" if name=="events" else pk
                c.execute(f"CREATE TABLE {table} AS SELECT * FROM input_frame ORDER BY {order}")
                if name != "extracted":
                    c.execute(f"ALTER TABLE {table} ADD PRIMARY KEY ({pk})")
                c.unregister("input_frame")

        self.db.execute("CHECKPOINT")

    def _apply(self, snap, delta):
        with self.db.cursor() as c:
            c.execute("BEGIN TRANSACTION")
            try:
                for name,ids in delta.deletes.items():
                    c.execute(f"DELETE FROM {self._table(snap,name)} WHERE {key(name)} IN (SELECT unnest(?))",
                              [list(ids)])
                for name,frame in delta.upserts.items():
                    c.register("patch",frame.to_arrow())
                    pk = key(name)
                    table = self._table(snap,name)
                    c.execute(f"MERGE INTO {table} t USING patch p ON t.{pk}=p.{pk} "
                              "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
                    c.unregister("patch")
                c.execute("COMMIT")
            except Exception:
                c.execute("ROLLBACK")
                raise
        return {"affected_tables":len(set(delta.deletes)|set(delta.upserts))}

    def _begin_read(self, snap):
        c = self.db.cursor()
        try:
            c.execute("BEGIN TRANSACTION")
            c.execute(f"SELECT event_id FROM {self._table(snap,'events')} LIMIT 1").fetchall()
        except Exception:
            c.close()
            raise
        self._thread.reader = c

    def _end_read(self):
        self._thread.reader.close()
        del self._thread.reader

    @contextmanager
    def _reader(self):
        if hasattr(self._thread,"reader"):
            yield self._thread.reader
        else:
            with self.db.cursor() as c:
                yield c

    def _read(self,snap,name):
        with self._reader() as c:
            keys=",".join(f'"{key}"' for key in snap.schemas[name])
            return pl.from_arrow(c.execute(f"SELECT {keys} FROM {self._table(snap,name)}").to_arrow_table())

    def _query(self,sql,args):
        with self._reader() as c:
            return c.execute(sql,args).fetchall()

    def measure_resources(self):
        size = sum(p.stat().st_size for p in Path(self._tmp.name).rglob("*") if p.is_file())
        return dict(snapshot_bytes=size, storage_bytes=size)

    def _remove(self,snap):
        self.db.execute(f"DROP SCHEMA IF EXISTS {snap.key} CASCADE")

    def _close(self):
        self.db.close()
        self._tmp.cleanup()
