"""Query a isolated Gold MongoDB database through the Trino connector."""
from contextlib import closing
from time import perf_counter
import os
import polars as pl

from .sql import SQL
from .mongodb import MongoDB
from .base import restore,portable


class Trino(SQL):
    direct = True

    def initialize(self):
        self._connections=[]
        self.source=MongoDB()
        self.source.initialize()
        self.version=self._query("SELECT version()",[])[0][0]

    def _connect(self):
        from trino.dbapi import connect
        if getattr(self._thread,"connection",None) is not None:
            return self._thread.connection
        conn = connect(host=os.environ.get("PHASE6_TRINO_HOST","trino"),port=8080,
                       user="phase6",catalog="mongo",timezone="UTC",request_timeout=60)
        self._connections.append(conn)
        self._thread.connection = conn
        return conn

    def _table(self,snap,name):
        return f'mongo."{snap.key}"."{name}"'

    def _contains(self,key):
        return f'strpos("{key}", ?) > 0'

    def _load(self,snap,frames):
        self.source._load(snap,frames)
        start = perf_counter()
        types={pl.Int64:"bigint",pl.UInt32:"bigint",pl.Int32:"bigint",pl.Float64:"double",
               pl.Boolean:"boolean",pl.String:"varchar",pl.Null:"varchar"}
        # Explicit schema prevents connector inference from a row with nulls.
        meta=self.source.client[snap.key]["_schema"]
        for name,frame in frames.items():
            fields=[{"name":k,"type":types[t],"hidden":False}
                    for k,t in portable(frame.head(0)).schema.items()]
            meta.insert_one({"table":name,"fields":fields})
        self.setup = dict(self.source.setup,connector_schema_ms=(perf_counter()-start)*1000)

    def _apply(self,snap,delta):
        return self.source._apply(snap,delta)

    def _query(self,sql,args):
        with closing(self._connect().cursor()) as cur:
            cur.execute(sql,args or None)
            return [tuple(row) for row in cur.fetchall()]

    def _read(self,snap,name):
        schema=snap.schemas[name]
        cols=",".join(f'"{k}"' for k in schema)
        chunks=[]
        with closing(self._connect().cursor()) as cur:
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
            return {"connector_snapshot_bytes":stats["storageSize"],"index_bytes":stats["indexSize"],
                    "storage_bytes":stats["storageSize"]+stats["indexSize"]}

    def _remove(self,snap):
        self.source._remove(snap)

    def _close(self):
        for conn in self._connections:
            conn.close()
        self.source._close()
