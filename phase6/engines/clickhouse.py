"""Stable version keys and tombstones. Include FINAL in every timed read."""
import os
import polars as pl

from .base import portable,restore
from .sql import SQL
from phase6.synchronization.changes import key


class ClickHouse(SQL):
    def initialize(self):
        import clickhouse_connect
        self.client=clickhouse_connect.get_client(host=os.environ.get("PHASE6_CH_HOST","clickhouse"),
                    username="analytics",password=os.environ["PHASE6_CH_PASSWORD"],
                    autogenerate_session_id=False,settings={"max_threads":2,"max_memory_usage":700*1024**2,
                    "optimize_move_to_prewhere_if_final":0,"join_use_nulls":1})
        self.version=str(self.client.server_version)

    def _table(self,snap,name):
        return f"(SELECT * FROM {snap.key}.{name} FINAL WHERE _deleted=0)"

    def _contains(self,key):
        return f'position("{key}", {{term:String}})>0'

    def _load(self,snap,frames):
        self.client.command(f"CREATE DATABASE {snap.key}")
        for name,frame in frames.items():
            data=portable(frame)
            types={pl.Int64:"Int64",pl.Int32:"Int32",pl.UInt32:"UInt32",pl.String:"String",
                   pl.Boolean:"Bool",pl.Float64:"Float64",pl.Null:"String"}
            fields=",".join(f'"{key}" Nullable({types[dtype]})' for key,dtype in data.schema.items())
            table = f"{snap.key}.{name}"
            # Only immutable keys may participate in replacement. Country/time
            # corrections must not leave a prior row in a different partition.
            self.client.command(f"CREATE TABLE {table} ({fields}, _entity String CODEC(ZSTD(1)), "
                                "_version UInt64, _deleted UInt8) "
                                "ENGINE=ReplacingMergeTree(_version) ORDER BY _entity")
            self._insert(table,name,data,0)

    def _insert(self, table, name, data, revision):
        for part in data.iter_slices(16000):
            rows = part.with_columns(pl.col(key(name)).alias("_entity"),
                                     pl.lit(revision).alias("_version"),pl.lit(0).alias("_deleted"))
            self.client.insert(table,rows.rows(),column_names=rows.columns)

    def _apply(self,snap,delta):
        for name,frame in delta.upserts.items():
            self._insert(f"{snap.key}.{name}",name,portable(frame),delta.revision)
        for name,ids in delta.deletes.items():
            self.client.insert(f"{snap.key}.{name}",[(k,delta.revision,1) for k in ids],
                               column_names=["_entity","_version","_deleted"])
        return dict(affected_tables=len(set(delta.upserts)|set(delta.deletes)))

    def _query(self,sql,args):
        result=self.client.query(sql,parameters=args if isinstance(args,dict) else ({"term":args[0]} if args else None))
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
            # The system log table is created lazily after its first flush.
            exists=self.client.query("EXISTS TABLE system.part_log").result_rows[0][0]
            cost=self.client.query("SELECT count(), sum(duration_ms), sum(read_bytes), sum(size_in_bytes) "
                                   "FROM system.part_log WHERE database={db:String} AND event_type='MergeParts'",
                                   parameters={"db":snap.key}).result_rows[0] if exists else (None,)*4
            return dict(snapshot_bytes=size[0], storage_bytes=size[0],index_memory_bytes=size[1],
                        logged_merges=cost[0],merge_ms=cost[1],merge_read_bytes=cost[2],merge_bytes=cost[3])

    def _remove(self,snap):
        self.client.command(f"DROP DATABASE IF EXISTS {snap.key} SYNC")

    def _close(self):
        self.client.close()
