"""Synthetic W5 integration: updates, late arrival, stale capture and rebuild.

Real Kafka and production Runtime; private data only. Existing frozen NLP
rules/models stay unchanged. This is not a crawl or performance measurement.
"""
import argparse,json,sys
from datetime import datetime,timezone
from pathlib import Path
from uuid import uuid4
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import duckdb
import polars as pl
from kafka import KafkaProducer
from a2.config import atomic_json
from artifact_io import export_evidence
from auxiliary import activate_frozen
from experiment import current,core_fingerprint,digest,freeze_harness
from streaming.message import normalize_article
from streaming.pipeline import clean_article


def run(args):
    experiment=current(args.experiment)
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    activate_frozen(experiment)
    name='P0-updates-'+args.processor+'-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work=Path('/work')/experiment.name/name;work.mkdir(parents=True)
    target=experiment/'update_checks'/name
    original=ROOT/'data_artifacts/dashboard_current.json';original_sha=digest(original)
    import a2.runtime as runtime_module
    import a2.producer as producer_module
    import a2.publish as publisher_module
    runtime_module.BOOTSTRAP=producer_module.BOOTSTRAP=args.bootstrap
    runtime_module.HOME=work/'runtime';runtime_module.HOME.mkdir()
    runtime_module.STATUS=runtime_module.HOME/'live_status.json';runtime_module.STOP=runtime_module.HOME/'stop.request'
    publisher_module.DATA_ARTIFACTS_DIR=work/'ui'
    settings=dict(run_id=name,topic='role-'+name.lower(),group='role-'+name.lower()+'-consumer',
                  state=str(work/'journal.duckdb'),silver=str(work/'silver'),stream=str(work/'provisional.duckdb'),
                  canonical=str(work/'canonical.duckdb'),outbox=str(work/'unused_outbox.json'))
    report={'id':name,'status':'running','source_sha256':source,'profile':'synthetic-W5-not-performance',
            'processor':args.processor,
            'cases':{},'harness_sha256':freeze_harness(work),
            'scope':'Same-URL update, out-of-order article, stale capture, offset replay and obsolete-cache repair; not process crash or broker failure'}
    first=dict(source='tuoitre',title='Xe tải va chạm xe máy tại Cầu Giấy, Hà Nội, 2 người tử vong',
               description='Tai nạn xảy ra trên đường Xuân Thủy, quận Cầu Giấy, Hà Nội.',content='',
               link='https://tuoitre.vn/role-update-fixture.htm',pub_date='2026-11-17T08:00:00+07:00',
               crawled_at='2026-12-01T08:00:00+00:00')
    revised=dict(first,title=first['title'].replace('2 người','3 người'),crawled_at='2026-12-01T09:00:00+00:00')
    late=dict(first,source='vnexpress',link='https://vnexpress.net/role-late-fixture.html',
              title='Hà Nội: 2 người chết khi xe máy bị ôtô tải đâm',
              description='Lực lượng cứu hộ xác nhận vụ tông xe trên đường Xuân Thủy, quận Cầu Giấy, Hà Nội. Hai phương tiện va chạm vào sáng 17/11/2026.',
              pub_date='2026-11-17T07:30:00+07:00')
    retract=dict(first,title='Dự báo thời tiết Hà Nội',description='Trời có mây, nhiệt độ giảm.',
                 crawled_at='2026-12-01T10:00:00+00:00')
    key_a=clean_article(normalize_article(first))['article_key'];key_b=clean_article(normalize_article(late))['article_key']
    runtime=producer=adapter=None;messages=[]
    original_prepare=runtime_module.prepare
    def check(name,expected_keys):
        catalog=pl.read_parquet(work/'silver/catalog.parquet')
        actual=set(catalog.filter((pl.col('accident_label')=='accident') & ~pl.col('is_duplicate'))['article_key'])
        assert actual==set(expected_keys),(name,'scope keys differ',actual)
        counts={}
        for mode,prefix in [('canonical','canonical_'),('provisional','provisional_')]:
            with duckdb.connect(str(work/(mode+'.duckdb')),read_only=True) as db:
                keys={row[0] for row in db.execute(f'SELECT article_key FROM {prefix}articles').fetchall()}
                assert keys==actual,(name,mode,'Gold articles differ')
                counts[mode]=db.execute(f'SELECT count(*) FROM {prefix}events').fetchone()[0]
        report['cases'][name]={'passed':True,'confirmed_keys':sorted(actual),'events':counts,
                               'revision':runtime.state.meta('revision'),'committed':runtime.consumer.committed(runtime.tp)}
        atomic_json(work/'update_validation.json',report)
        return catalog
    def send(row):
        envelope={'article':row,'bronze_reference':'synthetic-W5/'+name,'schema_version':1,'input_kind':'synthetic-update-fixture'}
        messages.append(envelope);producer.send(settings['topic'],value=envelope).get(timeout=120)
        producer.flush(timeout=120);return runtime.drain(force_batch=True)
    try:
        from processors.sdk_registry import create
        adapter,scope=create(args.processor)
        report['processor_scope']=scope
        if adapter:
            runtime_module.prepare=adapter.prepare
            if hasattr(adapter,'jar_sha256'):report['engine_jar_sha256']=adapter.jar_sha256
        runtime=runtime_module.Runtime(settings,batch_seconds=900,enrich=False)
        producer=KafkaProducer(bootstrap_servers=args.bootstrap,acks='all',retries=10,
                 max_in_flight_requests_per_connection=1,
                 value_serializer=lambda value:json.dumps(value,ensure_ascii=False).encode('utf-8'))
        send(first);check('initial',[key_a])
        send(revised);catalog=check('same_url_update',[key_a])
        assert catalog.filter(pl.col('article_key')==key_a)['fatalities'].item()==3
        assert runtime.state.counts()['articles']==1
        send(late);check('late_article',[key_a,key_b])
        send(retract);catalog=check('retraction_removes_old_gold',[key_b])
        assert catalog.filter(pl.col('article_key')==key_a)['fatalities'].item() is None
        revision=runtime.state.meta('revision')
        send(first);catalog=check('stale_capture_ignored',[key_b])
        assert runtime.state.meta('revision')==revision
        assert catalog.filter(pl.col('article_key')==key_a)['title'].item()==retract['title']
        runtime.consumer.seek(runtime.tp,0)
        replay=runtime.drain(force_batch=True)
        assert replay['consumed']['replayed']==len(messages)
        assert runtime.state.meta('revision')==revision
        check('same_offsets_replayed',[key_b])
        runtime.close();runtime=None
        # Intentionally poison only this trial's cache and closed Gold stores.
        cache=work/'silver/catalog.parquet'
        catalog=pl.read_parquet(cache).with_columns(pl.when(pl.col('article_key')==key_b).then(pl.lit(999)).otherwise(pl.col('fatalities')).alias('fatalities'))
        catalog.write_parquet(cache)
        atomic_json(work/'silver/processing_version.json',{'version':'obsolete-synthetic-version-marker'})
        for mode,prefix in [('canonical','canonical_'),('provisional','provisional_')]:
            with duckdb.connect(str(work/(mode+'.duckdb'))) as db:
                db.execute(f'UPDATE {prefix}events SET total_fatalities=999')
        runtime=runtime_module.Runtime(settings,batch_seconds=900,enrich=False)
        outcome=runtime.drain(force_batch=True)
        assert outcome['consumed']['received']==0
        catalog=check('obsolete_version_rebuild',[key_b])
        assert catalog.filter(pl.col('article_key')==key_b)['fatalities'].item()==2
        for mode,prefix in [('canonical','canonical_'),('provisional','provisional_')]:
            with duckdb.connect(str(work/(mode+'.duckdb')),read_only=True) as db:
                values=db.execute(f'SELECT total_fatalities,total_injuries FROM {prefix}events').fetchall()
                assert values and all(row==(2,None) for row in values),values
        assert runtime.consumer.committed(runtime.tp)==len(messages)
        report['status']='passed'
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        cleanup_errors=[]
        for component,instance,options in [('producer',producer,{'timeout':10}),('runtime',runtime,{}),('processor',adapter,{})]:
            if instance:
                try:instance.close(**options)
                except BaseException as error:cleanup_errors.append({'component':component,'error':repr(error)})
        runtime_module.prepare=original_prepare
        if adapter:
            report['processor_calls']=adapter.calls
            for attribute in ('engine_jobs','stream_progress'):
                if hasattr(adapter,attribute):report[attribute]=getattr(adapter,attribute)
        if cleanup_errors:report.update(status='failed',cleanup_errors=cleanup_errors)
        report['production_pointer_unchanged']=digest(original)==original_sha
        report['business_source_unchanged']=core_fingerprint()==source
        if not report['production_pointer_unchanged'] or not report['business_source_unchanged']:report['status']='invalid'
        atomic_json(work/'synthetic_messages.json',messages)
        atomic_json(work/'update_validation.json',report)
        export_evidence(work,target)
        print(json.dumps({'id':name,'status':report['status'],'cases':list(report['cases'])}),flush=True)
        if report['status']=='invalid':
            raise RuntimeError('Update gate invalidated by changed production pointer or business code; inspect update_validation.json')
        if cleanup_errors:raise RuntimeError('Update gate cleanup failed; evidence preserved')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--processor',choices=['polars','spark','structured','flink','hadoop','storm','kafkastreams'],default='polars')
    parser.add_argument('--bootstrap',default='kafka:9092');run(parser.parse_args())
