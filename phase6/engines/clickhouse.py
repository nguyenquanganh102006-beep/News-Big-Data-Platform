"""Immutable generation databases. No FINAL/merge timing assumptions."""
import os
import polars as pl

from .base import portable,restore
from .sql import SQL


class ClickHouse(SQL):
    def initialize(self):
        import clickhouse_connect
        self.client=clickhouse_connect.get_client(host=os.environ.get("PHASE6_CH_HOST","clickhouse"),
                    username="analytics",password=os.environ["PHASE6_CH_PASSWORD"],
                    autogenerate_session_id=False,settings={"max_threads":2,"max_memory_usage":700*1024**2})
        self.version=str(self.client.server_version)

    def _table(self,snap,name):
        return f"{snap.key}.{name}"

    def _contains(self,key):
        return f'position("{key}", {{term:String}})>0'

    def _load(self,snap,frames):
        self.client.command(f"CREATE DATABASE {snap.key}")
        for name,frame in frames.items():
            data=portable(frame)
            types={pl.Int64:"Int64",pl.Int32:"Int32",pl.UInt32:"UInt32",pl.String:"String",
                   pl.Boolean:"Bool",pl.Float64:"Float64",pl.Null:"String"}
            fields=",".join(f'"{key}" Nullable({types[dtype]})' for key,dtype in data.schema.items())
            sort={"events":"ifNull(country,''), ifNull(p_utc,''), ifNull(event_id,'')",
                  "links":"ifNull(event_id,''), ifNull(article_key,'')",
                  "catalog":"ifNull(source,''), ifNull(p_month,'')"}.get(name,"ifNull(article_key,'')")
            table=self._table(snap,name)
            self.client.command(f"CREATE TABLE {table} ({fields}) ENGINE=MergeTree ORDER BY ({sort})")
            for part in data.iter_slices(16000):
                self.client.insert(table,part.rows(),column_names=data.columns)

    def _query(self,sql,args):
        result=self.client.query(sql,parameters={"term":args[0]} if args else None)
        return [tuple(r) for r in result.result_rows]

    def _read(self,snap,name):
        schema=snap.schemas[name]
        cols=",".join(f'"{key}"' for key in schema)
        chunks=[]
        with self.client.query_row_block_stream(f"SELECT {cols} FROM {self._table(snap,name)}") as blocks:
            for block in blocks:
                chunks.append(restore(block,schema))
        return pl.concat(chunks) if chunks else pl.DataFrame(schema=schema)

    def measure_resources(self):
        with self.pin() as snap:
            size=self.client.query("SELECT sum(bytes_on_disk),sum(primary_key_bytes_in_memory) "
                                   "FROM system.parts WHERE active AND database={db:String}",
                                   parameters={"db":snap.key}).result_rows[0]
            return {"snapshot_bytes":size[0],"index_memory_bytes":size[1]}

    def _remove(self,snap):
        self.client.command(f"DROP DATABASE IF EXISTS {snap.key} SYNC")

    def _close(self):
        self.client.close()
