"""Legacy only. Use python -m main --history --once for A2.
Drain historical Bronze through Kafka; merge saved history, build both Golds.

Repeat this command as new immutable crawler shards arrive. Checkpoints acknowledge
only broker-ACKed shards; Kafka journal commits before offset acknowledgement.
"""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import time
import traceback

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))
import polars as pl
import pyarrow.parquet as pq
from kafka import KafkaConsumer, TopicPartition
from a2.config import atomic_json, BOOTSTRAP
from a2.producer import ensure_topic, producer
from a2.state import signature
from a2.bulk_state import BulkState as State
from a2.processing import prepare, version
from dashboard.bilingual import stage, activate
from publish_bilingual_dashboard import validate
from streaming.message import normalize_article
from streaming.pipeline import clean_article
from preprocessors.history_urls import invalid_history_url

HOME=ROOT/'data_artifacts/history_2026/pipeline'


def main():
    HOME.mkdir(parents=True,exist_ok=True)
    status={'started_at':datetime.now(timezone.utc).isoformat(),'pid':os.getpid()}
    last_print=0.;last_phase=None
    def report(phase,**fields):
        nonlocal last_print,last_phase
        status.update(phase=phase,updated_at=datetime.now(timezone.utc).isoformat(),**fields)
        atomic_json(HOME/'progress.json',status)
        if phase!=last_phase or time.monotonic()-last_print>=10:
            print(json.dumps(status,default=str),flush=True);last_print=time.monotonic();last_phase=phase
    pointer = ROOT/'data_artifacts/dashboard_current.json'
    if not pointer.exists() or json.loads(pointer.read_bytes()).get("serving") == "merged":
        raise SystemExit("For A2 run python -m main --history --once")
    original=HOME/'legacy_manifest.json'
    if not original.exists():
        atomic_json(original,json.loads((ROOT/'data_artifacts/dashboard_current.json').read_text(encoding='utf-8')))
    legacy=json.loads(original.read_text(encoding='utf-8'))
    oldpath=ROOT/'data_artifacts'/legacy['path']/'articles.parquet'
    old=pl.read_parquet(oldpath)
    topic='news-history-2026-v1';group='news-history-2026-v1'
    ensure_topic(topic)
    outbox=HOME/'outbox.json'; sent=json.loads(outbox.read_text()) if outbox.exists() else {}
    from crawl_history_2026 import sources
    domain_sources={row['domain']:row['source'] for row in sources()}
    files=[oldpath,*sorted((ROOT/'data/bronze/history_2026').glob('*/*.parquet'))]
    messages=0;skipped_undated=0;invalid_rows=0
    report('kafka_producing',input_shards=len(files))
    with closing(producer()) as client:
        for path in files:
            identity=str(path.relative_to(ROOT));digest=hashlib.sha256(path.read_bytes()).hexdigest()
            if sent.get(identity,{}).get('sha256')==digest: continue
            frame=pl.read_parquet(path);pending=[];accepted=0;file_invalid=0
            for row_index,row in enumerate(frame.iter_rows(named=True)):
                if row.get('pub_date') is None:
                    skipped_undated+=1;continue
                if row.get('source_domain') in domain_sources: row['source']=domain_sources[row['source_domain']]
                # Do not serialize derived Silver fields as if they were fresh Bronze facts.
                raw={k:row.get(k) or '' for k in ('source','title','description','content','link','pub_date')}
                raw['pub_date']=str(raw['pub_date'])
                observed=row.get('crawled_at') or row.get('collected_at') or row.get('system_created_at')
                if observed:raw['crawled_at']=str(observed)
                try:
                    if path!=oldpath and (invalid:=invalid_history_url(raw['link'],row.get('source_domain'))):raise ValueError(invalid)
                    clean_article(normalize_article(raw))
                except (ValueError,TypeError) as error:
                    file_invalid+=1;invalid_rows+=1
                    rejected=hashlib.sha256(f'{identity}:{row_index}:{digest}'.encode()).hexdigest()
                    atomic_json(HOME/'invalid_bronze'/f'{rejected}.json',dict(input=identity,row=row_index,error=str(error),article=raw))
                    continue
                envelope=dict(article=raw,bronze_reference=identity,bronze_sha256=digest,
                              input_kind='legacy_saved_catalog' if path==oldpath else
                                  'article_body_enrichment' if path.name.startswith('body_accidents_') else 'historical_bronze',schema_version=1)
                pending.append(client.send(topic,value=envelope));accepted+=1
                if len(pending)>=256:
                    for future in pending:future.get(timeout=120)
                    pending=[]
            for future in pending:future.get(timeout=120)
            client.flush(timeout=120);messages+=accepted
            sent[identity]=dict(sha256=digest,rows=accepted,invalid_rows_retained=file_invalid,acknowledged_at=datetime.now(timezone.utc).isoformat())
            atomic_json(outbox,sent)
            report('kafka_producing',messages_sent=messages,acknowledged_shards=len(sent),legacy_undated_retained=skipped_undated,invalid_bronze_rows_retained=invalid_rows)
    state=State(HOME/'state.duckdb')
    consumer=KafkaConsumer(bootstrap_servers=BOOTSTRAP,group_id=group,enable_auto_commit=False,
                           max_poll_records=512,max_poll_interval_ms=1800000,max_partition_fetch_bytes=8388608)
    partition=TopicPartition(topic,0);consumer.assign([partition]);consumer.seek(partition,consumer.committed(partition) or 0)
    try:
        target=consumer.end_offsets([partition])[partition]
        while consumer.position(partition)<target:
            records=[r for batch in consumer.poll(timeout_ms=1000).values() for r in batch]
            if not records:continue
            stats=state.ingest(records)
            # Journal is durable before the broker offset advances. Derived projections
            # are rebuilt independently from the journal after any interruption.
            consumer.commit()
            report('kafka_consuming',target=target,committed=consumer.position(partition),last_batch=stats,counts=state.counts())
        counts=state.counts()
        if counts['quarantined']:raise ValueError(f'Quarantined records require review: {counts}')
        frame=state.frame()
    finally:consumer.close();state.close()
    # Existing reviewed rows win unless new content actually changes the input.
    known={r['article_key']:r for r in old.iter_rows(named=True)}
    expected_domains={row['source']:row['domain'] for row in sources()}
    invalid=[]
    for row in frame.iter_rows(named=True):
        if row['article_key'] not in known and (reason:=invalid_history_url(row['link'],expected_domains.get(row['source']))):
            invalid.append(dict(article_key=row['article_key'],invalid_reason=reason))
    if invalid:
        invalid_frame=pl.DataFrame(invalid)
        frame.join(invalid_frame,on='article_key',how='inner').write_parquet(HOME/'invalid_journal_resources.parquet')
        frame=frame.filter(~pl.col('article_key').is_in(invalid_frame['article_key'].implode()))
    report('validating_article_urls',journal_invalid_resources_retained=len(invalid),journal_valid_articles=frame.height)
    fresh=[]
    for row in frame.iter_rows(named=True):
        previous=known.get(row['article_key'])
        normalized_previous=None
        if previous:
            normalized_previous=clean_article(normalize_article(dict(previous,pub_date=str(previous.get('pub_date') or row['pub_date']))))
        if previous and not row.get('description') and row.get('title')==normalized_previous.get('title'):
            # News sitemaps supply a headline/date, often no summary. Absence of
            # a newer summary must not erase an already saved lead for that title.
            row['description']=normalized_previous.get('description') or ''
            row['input_fingerprint']=signature(row)
        if previous and previous.get('pub_date') is not None and all(str(normalized_previous.get(k) or '')==str(row.get(k) or '') for k in ('title','description','content')):continue
        fresh.append(row)
    report('shared_normalize_dedup_filter_extract',new_or_changed=len(fresh),journal_articles=frame.height)
    if fresh:
        prepared,_=prepare(pl.DataFrame(fresh,infer_schema_length=None),ROOT/'data/silver/history_2026',enrich=False)
        changed=set(prepared['article_key'])
        old=old.filter(~pl.col('article_key').is_in(list(changed)))
        catalog=pl.concat([old,prepared],how='diagonal_relaxed')
    else:catalog=old
    catalog_path=ROOT/'data/silver/history_2026/merged_catalog.parquet';catalog_path.parent.mkdir(parents=True,exist_ok=True)
    catalog.write_parquet(catalog_path)
    report('batch_and_stream_matching',merged_articles=catalog.height,broker=dict(topic=topic,group=group,counts=counts))
    stage_file,manifest=stage(catalog_path=catalog_path)
    manifest.update(architecture='A2-history-bilingual',kafka=dict(topic=topic,group=group,counts=counts),
                    crawl_progress=str(HOME.parent),legacy_undated_retained=old['pub_date'].null_count(),
                    processing_version=version(),kafka_watermark=target,
                    invalid_journal_resources_retained=len(invalid),
                    historical_ingestion=dict(shards=len(sent)-1,broker_acknowledged_messages=sum(x['rows'] for x in sent.values()),
                                              legacy_catalog=str(oldpath),new_input_requires_2026_publication_evidence=True))
    manifest['pipeline_counts']['kafka']=counts
    atomic_json(stage_file,manifest)
    report('validating_dashboard',staged=str(stage_file))
    validate(stage_file);activate(stage_file)
    report('published',snapshot=manifest['path'],pipeline_counts=manifest['pipeline_counts'])


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--watch',action='store_true',help='Publish new shards after each completed generation')
    parser.add_argument('--follow-crawl',action='store_true',help='Finite backfill: stop after crawler finishes and its last shards are published')
    parser.add_argument('--follow-min-rows',type=int,default=50000,help='Backfill publication quantum; always publish the final smaller remainder')
    args=parser.parse_args()
    failed_attempts=0;finished=False
    while not (HOME.parent/'STOP').exists():
        try:main()
        except Exception as error:
            failed_attempts+=1
            if not (args.watch or args.follow_crawl) or failed_attempts>=3:raise
            traceback.print_exc()
            atomic_json(HOME/'failure.json',dict(error=repr(error),at=datetime.now(timezone.utc).isoformat()))
            time.sleep(30)
            continue
        failed_attempts=0
        if not (args.watch or args.follow_crawl):break
        # Remain responsive to STOP, without rebuilding identical projections.
        while not (HOME.parent/'STOP').exists():
            time.sleep(15)
            checkpoint=json.loads((HOME/'outbox.json').read_text())
            pending=[p for p in (ROOT/'data/bronze/history_2026').glob('*/*.parquet')
                     if str(p.relative_to(ROOT)) not in checkpoint]
            complete=(HOME.parent/'finished.json').exists()
            pending_rows=sum(pq.ParquetFile(path).metadata.num_rows for path in pending)
            if pending and (not args.follow_crawl or complete or pending_rows>=args.follow_min_rows):break
            if args.follow_crawl and (HOME.parent/'finished.json').exists():
                finished=True;break
        if finished:break
