"""P2 Delta transaction/history smoke on private raw data, no NLP ranking.

Uses Spark/Delta versions already pinned in roles-v1. Dependency resolution and
session startup are reported separately. Row ordinal is a probe surrogate, not
a replacement for the application's article/event identity. No VACUUM is run.
"""
import argparse
from datetime import datetime,timezone
from importlib.metadata import version
import json
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import pyarrow as pa
import pyarrow.parquet as parquet
from a2.config import atomic_json
from experiment import current,digest,core_fingerprint,freeze_harness
from file_formats import logical_digest


def run(args):
    assert os.name=='posix' and Path(args.work_root).resolve()==Path('/work'),'Run in the isolated Linux work volume'
    assert version('delta-spark')=='3.3.2' and version('pyspark')=='3.5.6','Freeze a different profile for another Spark/Delta version'
    experiment=current(args.experiment).resolve()
    assert Path(args.dataset).name==args.dataset
    dataset=experiment/'datasets'/args.dataset
    metadata=json.loads((dataset/'manifest.json').read_text())
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source and digest(dataset/'raw.parquet')==metadata['raw_sha256']
    table=parquet.read_table(dataset/'raw.parquet')
    if args.limit:table=table.slice(0,args.limit)
    rows=table.to_pylist();assert len(rows)>=2 and '_role_row_id' not in table.column_names
    columns=table.column_names
    expected=[dict(row,_role_row_id=index) for index,row in enumerate(rows)]
    midpoint=len(rows)//2
    name='P2-delta-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work=Path('/work')/experiment.name/name;work.mkdir(parents=True,exist_ok=False)
    artifact=experiment/'table_checks'/name;artifact.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'id':name,'status':'running','candidate':'delta-lake','core_sha256':source,
        'dataset':args.dataset,'dataset_sha256':metadata['raw_sha256'],'rows':len(rows),'limit':args.limit,
        'scope':'Functional append/idempotent retry/update/history/time travel/export; not NLP, storage winner, concurrency or crash proof',
        'row_identity':'Synthetic ordinal for this isolated table probe; application article_key is unchanged',
        'runtime':{'delta-spark':version('delta-spark'),'pyspark':version('pyspark')},
        'harness_sha256':freeze_harness(artifact),'timings_seconds':{}}
    spark=None
    try:
        from delta import configure_spark_with_delta_pip
        from delta.tables import DeltaTable
        from pyspark.sql import SparkSession,functions as F
        from pyspark.sql.types import StructType,StructField,StringType,LongType
        started=time.perf_counter()
        builder=(SparkSession.builder.master('local[2]').appName('role-delta-functional')
            .config('spark.driver.memory','1g').config('spark.sql.shuffle.partitions','2')
            .config('spark.hadoop.fs.defaultFS','file:///')
            .config('spark.sql.session.timeZone','UTC').config('spark.ui.enabled','false')
            .config('spark.sql.parquet.compression.codec','uncompressed')
            .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
            .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog'))
        spark=configure_spark_with_delta_pip(builder).getOrCreate();spark.sparkContext.setLogLevel('WARN')
        report['session_and_dependency_setup_seconds']=time.perf_counter()-started
        schema=StructType([StructField(column,StringType(),True) for column in columns]+[StructField('_role_row_id',LongType(),False)])
        path=str(work/'delta')
        first=spark.createDataFrame(expected[:midpoint],schema=schema)
        rest=spark.createDataFrame(expected[midpoint:],schema=schema)
        def write(frame,transaction,mode):
            started=time.perf_counter()
            (frame.write.format('delta').mode(mode).option('txnAppId',name)
                .option('txnVersion',transaction).save(path))
            return time.perf_counter()-started
        report['timings_seconds']['initial_write']=write(first,0,'errorifexists')
        delta=DeltaTable.forPath(spark,path)
        initial_version=delta.history(1).select('version').first()[0]
        report['timings_seconds']['append']=write(rest,1,'append')
        appended_version=delta.history(1).select('version').first()[0]
        assert appended_version>initial_version
        report['timings_seconds']['idempotent_retry']=write(rest,1,'append')
        assert delta.history(1).select('version').first()[0]==appended_version,'Retry unexpectedly created another transaction version'
        def values(version_number=None):
            reader=spark.read.format('delta')
            if version_number is not None:reader=reader.option('versionAsOf',version_number)
            return [row.asDict() for row in reader.load(path).orderBy('_role_row_id').collect()]
        assert values()==expected,'Append/retry lost, duplicated or changed raw values'
        title=(expected[0].get('title') or '')+' [role_delta_update_fixture]'
        started=time.perf_counter()
        delta.update(condition=F.col('_role_row_id')==0,set={'title':F.lit(title)})
        report['timings_seconds']['synthetic_update']=time.perf_counter()-started
        updated=[dict(row) for row in expected];updated[0]['title']=title
        assert values()==updated,'Synthetic update changed other rows or fields'
        assert values(initial_version)==expected[:midpoint],'Original snapshot no longer matches its raw values'
        assert values(appended_version)==expected,'Time travel lost the pre-update snapshot'
        export=work/'parquet_export'
        started=time.perf_counter()
        (spark.read.format('delta').load(path).orderBy('_role_row_id').coalesce(1)
            .write.mode('errorifexists').parquet(str(export)))
        report['timings_seconds']['snapshot_export']=time.perf_counter()-started
        exported=parquet.read_table(export).sort_by([('_role_row_id','ascending')])
        assert exported.to_pylist()==updated,'Exported Parquet snapshot differs'
        history=[json.loads(row) for row in delta.history().toJSON().collect()]
        assert len(history)>=3
        atomic_json(artifact/'history.json',history)
        report.update(status='passed',initial_version=initial_version,appended_version=appended_version,
            current_version=max(row['version'] for row in history),append_retry_idempotent=True,all_raw_values_checked=True,
            old_versions_preserved=True,export_logical_sha256=logical_digest(exported.select(columns)),
            synthetic_update={'row_id':0,'original_title':expected[0].get('title'),'new_title':title},work_path=str(work))
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        if spark:
            try:spark.stop()
            except BaseException as error:report.update(status='failed',cleanup_error=repr(error))
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        atomic_json(artifact/'table_validation.json',report)
        print(json.dumps({'id':name,'status':report['status']}),flush=True)
    assert report['status']=='passed'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--dataset',default='W0-500-s20261201-dated-v1')
    parser.add_argument('--limit',type=int,default=500);parser.add_argument('--work-root',default='/work')
    args=parser.parse_args()
    if args.limit<0:parser.error('limit must be nonnegative')
    run(args)
