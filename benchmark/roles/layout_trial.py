"""P2 filesystem/HDFS component probe using identical partitioned Parquet.

Includes manifest/checksum work in write timing. Read timings exclude subsequent
logical equality checks. No full-pipeline, DataNode recovery or HA claim here.
"""
import argparse
from collections import Counter
from datetime import datetime,timezone
import json
import os
from pathlib import Path,PurePosixPath
import platform
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import pyarrow as pa
import pyarrow.fs as afs
import pyarrow.parquet as parquet
from a2.config import atomic_json
from baseline import Resources
from experiment import current,digest,core_fingerprint,freeze_harness
from file_formats import raw_schema,logical_digest
from format_trial import timed
from raw_layout import ParquetLayout,layout


def run(args):
    experiment=current(args.experiment).resolve()
    assert Path(args.dataset).name==args.dataset
    dataset=experiment/'datasets'/args.dataset
    metadata=json.loads((dataset/'manifest.json').read_text())
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source and digest(dataset/'raw.parquet')==metadata['raw_sha256']
    original=parquet.read_table(dataset/'raw.parquet')
    expected_hash=logical_digest(original)
    table=original.cast(raw_schema(original.column_names),safe=True)
    assert logical_digest(table)==expected_hash
    parts=layout(table,args.shard_rows)
    months=Counter()
    for part in parts:months[part['month']]+=len(part['ordinals'])
    selected=max(months,key=lambda key:(months[key],key))
    selected_indices=sorted(index for part in parts if part['month']==selected for index in part['ordinals'])
    name='P2-layout-'+args.backend+'-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    artifact=experiment/'layout_checks'/name;artifact.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'trial_id':name,'status':'running','candidate':args.backend,'dataset':args.dataset,
        'dataset_sha256':metadata['raw_sha256'],'core_sha256':source,'repetition':args.repetition,
        'profile':'immutable-Parquet-layout-component','scope':'Raw write/full read/month pruning/small files; no NLP, full replay integration, restart or winner claim',
        'parquet_options':{'compression':'NONE','dictionary':False,'row_group_size':2048},
        'input_rows':table.num_rows,'input_logical_sha256':expected_hash,'shard_rows':args.shard_rows,
        'cache_profile':'first read after write and separately warm; OS cache not dropped',
        'write_timer_scope':'Partition plan and input casting excluded; data writes, file checksums and manifest commit included',
        'runtime':{'python':sys.version,'platform':platform.platform(),'pyarrow':pa.__version__},
        'harness_sha256':freeze_harness(artifact)}
    resources=Resources()
    try:
        if args.backend=='local':
            filesystem,report['filesystem_setup']=timed(afs.LocalFileSystem)
            if not Path(args.work_root).is_absolute():raise ValueError('Absolute private work root required')
            base=Path(args.work_root).resolve()
            root=(base/experiment.name/name).as_posix()
            report['backend_scope']='Local Linux volume when run under the worker; host filesystem diagnostics must remain separate'
        else:
            filesystem,report['filesystem_setup']=timed(lambda:afs.HadoopFileSystem(args.namenode,port=args.port,
                user='root',replication=1,default_block_size=64*1024*1024))
            root=str(PurePosixPath('/role-benchmark')/experiment.name/name)
            report['backend_scope']='HDFS single-host logical services, replication=1; no HA or physical multi-node claim'
            report['hdfs']={'namenode':args.namenode,'port':args.port,'replication':1,'default_block_size':64*1024*1024,
                            'hadoop_home':os.environ.get('HADOOP_HOME'),'libhdfs_dir':os.environ.get('ARROW_LIBHDFS_DIR')}
        report['filesystem_type']=filesystem.type_name;report['work_path']=root
        store=ParquetLayout(filesystem,root)
        with resources:
            manifest,report['write']=timed(lambda:store.write(table,parts))
            atomic_json(artifact/'layout_manifest.json',manifest)
            (restored,full_proof),report['full_read']=timed(store.read)
            assert logical_digest(restored)==expected_hash
            projection=[column for column in ('source','pub_date','link') if column in table.column_names]
            (subset,pruned),report['month_projection_read']=timed(lambda:store.read(selected,projection))
            assert logical_digest(subset)==logical_digest(table.take(pa.array(selected_indices,type=pa.int64())).select(projection))
            assert len(pruned['opened'])==sum(part['month']==selected for part in parts)
            (warm,_),report['warm_full_read']=timed(store.read)
            assert logical_digest(warm)==expected_hash
            # Byte integrity is verified independently, outside read timers.
            for part in manifest['parts']:assert store.checksum(part['path'])==part['sha256']
        report.update(status='passed',files=len(manifest['parts']),output_bytes=sum(part['bytes'] for part in manifest['parts']),
            logical_sha256=expected_hash,all_values_nulls_and_replay_order_preserved=True,
            selected_month=selected,selected_rows=subset.num_rows,full_read_proof=full_proof,pruning_proof=pruned,
            pruning_excludes_other_month_files=len(pruned['opened'])<len(manifest['parts']))
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        report['business_source_unchanged']=core_fingerprint()==source
        if not report['production_pointer_unchanged'] or not report['business_source_unchanged']:report['status']='invalid'
        atomic_json(artifact/'resources.json',resources.rows)
        atomic_json(artifact/'layout_validation.json',report)
        print(json.dumps({'trial':name,'status':report['status'],'report':str(artifact/'layout_validation.json')}),flush=True)
    assert report['status']=='passed'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True);parser.add_argument('--dataset',required=True)
    parser.add_argument('--backend',choices=['local','hdfs'],required=True)
    parser.add_argument('--work-root',default='/work');parser.add_argument('--namenode',default='namenode')
    parser.add_argument('--port',type=int,default=8020);parser.add_argument('--shard-rows',type=int,default=2048)
    parser.add_argument('--repetition',type=int,default=0)
    args=parser.parse_args()
    if args.shard_rows<=0:parser.error('shard rows must be positive')
    run(args)
