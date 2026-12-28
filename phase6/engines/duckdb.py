import os
from pathlib import Path
from tempfile import TemporaryDirectory
import polars as pl
import duckdb

from .sql import SQL


class DuckDB(SQL):
    def initialize(self):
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
                c.execute(f"CREATE TABLE {self._table(snap,name)} AS SELECT * FROM input_frame")
                c.unregister("input_frame")

    def _read(self,snap,name):
        with self.db.cursor() as c:
            keys=",".join(f'"{key}"' for key in snap.schemas[name])
            return pl.from_arrow(c.execute(f"SELECT {keys} FROM {self._table(snap,name)}").to_arrow_table())

    def _query(self,sql,args):
        with self.db.cursor() as c:
            return c.execute(sql,args).fetchall()

    def measure_resources(self):
        return {"snapshot_bytes":sum(p.stat().st_size for p in Path(self._tmp.name).rglob("*") if p.is_file())}

    def _remove(self,snap):
        self.db.execute(f"DROP SCHEMA IF EXISTS {snap.key} CASCADE")

    def _close(self):
        self.db.close()
        self._tmp.cleanup()
