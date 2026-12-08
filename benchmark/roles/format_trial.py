"""P2 isolated raw format trial, same nullable UTF-8 data and no compression.

Functional/component evidence only until N5, resource traces, HDFS, full replay,
and source/snapshot integration gates are complete. Never elects a winner.
"""
import argparse
from datetime import datetime,timezone
import importlib.metadata
import json
from pathlib import Path
import platform
import sys
import time
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import pyarrow as pa
import pyarrow.parquet as parquet
from a2.config import atomic_json
from experiment import current,digest,core_fingerprint,freeze_harness
from file_formats import RawFormat,logical_digest,raw_schema


def timed(function):
    started=time.perf_counter();cpu=time.process_time()
    result=function()
    return result,{'wall_seconds':time.perf_counter()-started,'process_cpu_seconds':time.process_time()-cpu}


def run(args):
    experiment=current(args.experiment).resolve()
    assert Path(args.dataset).name==args.dataset
    dataset=experiment/'datasets'/args.dataset
    metadata=json.loads((dataset/'manifest.json').read_text())
    expected=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==expected
    assert digest(dataset/'raw.parquet')==metadata['raw_sha256']
    original=parquet.read_table(dataset/'raw.parquet')
    # ORC uses UTF-8, not Arrow large_utf8: use the same conversion for every
    # candidate, before the timer. Values/nulls are checked after conversion.
    schema=raw_schema(original.column_names)
    expected_hash=logical_digest(original)
    table=original.cast(schema,safe=True)
    assert logical_digest(table)==expected_hash
    name='P2-format-'+args.format+'-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work=Path(args.work_root).resolve()/experiment.name/name
    if not Path(args.work_root).is_absolute():raise ValueError('Absolute private work root required')
    assert work.is_relative_to(Path(args.work_root).resolve())
    work.mkdir(parents=True,exist_ok=False)
    artifact=experiment/'format_checks'/name;artifact.mkdir(parents=True,exist_ok=False)
    report={'trial_id':name,'status':'running','candidate':args.format,'dataset':args.dataset,
            'dataset_sha256':metadata['raw_sha256'],'core_sha256':expected,
            'scope':'component raw file format; no whole-pipeline/NLP/winner claim',
            'compression':'none for all candidates','repetition':args.repetition,
            'logical_schema':str(schema),'input_rows':table.num_rows,'input_logical_sha256':expected_hash,
            'cache_profile':'first read after write; OS cache not dropped',
            'runtime':{'python':sys.version,'platform':platform.platform(),'pyarrow':pa.__version__},
            'work_path':str(work),'harness_sha256':freeze_harness(artifact)}
    atomic_json(artifact/'format_validation.json',report)
    try:
        adapter=RawFormat(args.format,table.column_names)
        if args.format=='avro':report['runtime']['fastavro']=importlib.metadata.version('fastavro')
        files=[]
        def write_all():
            for index,offset in enumerate(range(0,table.num_rows,args.shard_rows)):
                file=work/f'part-{index:06d}.{args.format}'
                adapter.write(file,table.slice(offset,args.shard_rows));files.append(file)
        _,report['write']=timed(write_all)
        restored,report['full_read']=timed(lambda:pa.concat_tables([adapter.read(file) for file in files]))
        actual=logical_digest(restored)
        assert restored.schema==schema and restored.num_rows==table.num_rows and actual==expected_hash
        projection=[column for column in ('source','pub_date','link') if column in table.column_names]
        projected,report['projection_read']=timed(lambda:pa.concat_tables([adapter.read(file,projection) for file in files]))
        assert logical_digest(projected)==logical_digest(table.select(projection))
        # Warm repeats remain separate, never silently pooled with first read.
        warmed,report['warm_full_read']=timed(lambda:pa.concat_tables([adapter.read(file) for file in files]))
        assert logical_digest(warmed)==expected_hash
        report.update(status='passed',output_logical_sha256=actual,files=len(files),
                      output_bytes=sum(file.stat().st_size for file in files),
                      file_inventory=[{'name':file.name,'bytes':file.stat().st_size,'sha256':digest(file)} for file in files],
                      projection=projection,all_values_and_nulls_preserved=True)
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==expected
        report['finished_at']=datetime.now(timezone.utc).isoformat()
        atomic_json(artifact/'format_validation.json',report)
        print(json.dumps(report,ensure_ascii=False),flush=True)
    assert report['business_source_unchanged']


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--dataset',required=True)
    parser.add_argument('--format',choices=['parquet','orc','avro'],required=True)
    parser.add_argument('--work-root',default='/work');parser.add_argument('--shard-rows',type=int,default=2048)
    parser.add_argument('--repetition',type=int,default=0)
    args=parser.parse_args()
    if args.shard_rows<=0:parser.error('shard rows must be positive')
    run(args)
