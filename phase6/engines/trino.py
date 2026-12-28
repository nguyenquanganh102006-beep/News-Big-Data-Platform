"""Query a private immutable MongoDB generation through the Trino connector."""
from contextlib import closing
import os
import polars as pl

from .sql import SQL
from .mongodb import MongoDB
from .base import restore,portable


class Trino(SQL):
    def initialize(self):
        self.source=MongoDB()
        self.source.initialize()
        self.version=self._query("SELECT version()",[])[0][0]

    def _connect(self):
        from trino.dbapi import connect
        return connect(host=os.environ.get("PHASE6_TRINO_HOST","trino"),port=8080,
                       user="phase6",catalog="mongo",timezone="UTC",request_timeout=60)

    def _table(self,snap,name):
        return f'mongo."{snap.key}"."{name}"'

    def _contains(self,key):
        return f'strpos("{key}", ?) > 0'

    def _load(self,snap,frames):
        self.source._load(snap,frames)
        types={pl.Int64:"bigint",pl.UInt32:"bigint",pl.Int32:"bigint",pl.Float64:"double",
               pl.Boolean:"boolean",pl.String:"varchar",pl.Null:"varchar"}
        # Explicit schema prevents connector inference from a row with nulls.
        meta=self.source.client[snap.key]["_schema"]
        for name,frame in frames.items():
            fields=[{"name":k,"type":types[t],"hidden":False}
                    for k,t in portable(frame.head(0)).schema.items()]
            meta.insert_one({"table":name,"fields":fields})

    def _query(self,sql,args):
        with closing(self._connect()) as db, closing(db.cursor()) as cur:
            cur.execute(sql,args or None)
            return [tuple(row) for row in cur.fetchall()]

    def _read(self,snap,name):
        schema=snap.schemas[name]
        cols=",".join(f'"{k}"' for k in schema)
        chunks=[]
        with closing(self._connect()) as db, closing(db.cursor()) as cur:
            cur.execute(f"SELECT {cols} FROM {self._table(snap,name)}")
            while True:
                rows=cur.fetchmany(8192)
                if not rows:
                    break
                chunks.append(restore(rows,schema))
        return pl.concat(chunks) if chunks else pl.DataFrame(schema=schema)

    def measure_resources(self):
        with self.pin() as snap:
            stats=self.source.client[snap.key].command("dbStats")
            return {"connector_snapshot_bytes":stats["storageSize"],"index_bytes":stats["indexSize"]}

    def _remove(self,snap):
        self.source._remove(snap)

    def _close(self):
        self.source._close()
