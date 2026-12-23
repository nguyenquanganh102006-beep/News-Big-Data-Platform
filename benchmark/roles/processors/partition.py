"""Common production dedup/cache/schema contract for row-parallel processors.

Only _execute changes between engines; filtering/extraction is the production
Python kernel. Global matching remains in the owner and is not distributed.
"""
import json,time
from pathlib import Path
import polars as pl


class PartitionProcessor:
    def __init__(self,partitions=2):
        self.partitions=partitions
        self.calls=[]

    def _execute(self,encoded,annotations,review_path,stamp,partitions):
        raise NotImplementedError

    def prepare(self,frame,directory,annotations=None,enrich=False):
        if enrich:raise ValueError('Network enrichment is excluded from processor comparison')
        import a2.processing as production
        from config.article_sources import ARTICLE_LANGUAGES
        from filters.run import write_parquet_atomic
        directory=Path(directory);directory.mkdir(parents=True,exist_ok=True)
        stamp=production.version();cache_path=directory/'catalog.parquet';stamp_path=directory/'processing_version.json'
        cached={}
        if cache_path.exists() and stamp_path.exists() and json.loads(stamp_path.read_text())['version']==stamp:
            cached={row['article_key']:row for row in pl.read_parquet(cache_path).iter_rows(named=True)}
        frame=frame.drop([column for column in frame.columns if column.startswith('prefilter_') or column in
                          ('rss_review_priority','rss_final_keep','english_scope_classification_required')])
        started=time.perf_counter();tagged=production.history_duplicates(frame);dedup_seconds=time.perf_counter()-started
        execution_started=time.perf_counter()
        # Keep global deduplication above the transport boundary. Only independent
        # row work may be sliced. Release each Python/JSON expansion before the next.
        size=getattr(self,"transport_rows",None)
        blocks=tagged.iter_slices(size) if size and tagged.height>size else (tagged,)
        parts=[]
        dirty_count=0
        for block in blocks:
            part,changed=self._prepare_block(block,cached,annotations,stamp)
            parts.append(part)
            dirty_count+=changed
        catalog=pl.concat(parts,how="vertical_relaxed",rechunk=False) if len(parts)>1 else parts[0]
        del parts,part
        catalog=catalog.with_columns(pl.col('source').replace_strict(ARTICLE_LANGUAGES).alias('language'))
        write_parquet_atomic(catalog,cache_path)
        production.atomic_json(stamp_path,dict(version=stamp,review_reference=str(production.REVIEW)))
        paths={}
        for source in sorted(catalog['source'].unique().to_list()):
            part=catalog.filter(pl.col('source')==source)
            write_parquet_atomic(part,directory/'deduplicated'/f'{source}.parquet')
            write_parquet_atomic(part.filter(~pl.col('is_duplicate')),directory/'filtered'/source/'classified.parquet')
            path=directory/'accidents'/f'{source}.parquet'
            write_parquet_atomic(part.filter(~pl.col('is_duplicate')&(pl.col('accident_label')=='accident')),path)
            paths[source]=path
        self.calls.append(dict(rows=tagged.height,dirty=dirty_count,dedup_driver_seconds=dedup_seconds,
                               row_execution_and_output_seconds=time.perf_counter()-execution_started))
        return catalog,paths

    def _prepare_block(self,tagged,cached,annotations,stamp):
        import a2.processing as production
        from config import EXTRACT_SCHEMA
        from events.adapter import json_text
        rows=tagged.to_dicts();dirty=[]
        for row in rows:
            old=cached.get(row['article_key'])
            if old and old['input_fingerprint']==row['input_fingerprint'] and old['is_duplicate']==row['is_duplicate']:
                row.update({name:old.get(name) for name in production.OUTPUT})
            else:dirty.append(row)
        fresh={}
        if dirty:
            encoded=[json_text(row) for row in dirty]
            output=self._execute(encoded,annotations or {},str(production.REVIEW),stamp,
                                 min(self.partitions,len(dirty)))
            # Free IPC buffers before assembling the final Arrow catalog.
            del encoded
            fresh={row['article_key']:row for row in map(json.loads,output)}
            del output
            if len(fresh)!=len(dirty) or set(fresh)!={row['article_key'] for row in dirty}:
                raise ValueError('Spark row task lost or duplicated article keys')
        result=[fresh.get(row['article_key'],row) for row in rows]
        # Small-corpus production dedup preserves ISO strings; its large-corpus
        # branch emits UTC Datetime. Preserve that contract and exact values,
        # rather than changing every small fixture to Datetime after JSON IPC.
        dates={row['article_key']:row['pub_date'] for row in rows}
        for row in result:row['pub_date']=dates[row['article_key']]
        catalog=pl.DataFrame(result,infer_schema_length=None,schema_overrides={'pub_date':tagged.schema['pub_date']})
        catalog=catalog.with_columns([pl.col(name).cast(dtype) for name,dtype in EXTRACT_SCHEMA.items()]+
                                    [pl.col(name).cast(pl.String) for name in ('body_fetch_status','body_fetch_url')])
        return catalog,len(dirty)

