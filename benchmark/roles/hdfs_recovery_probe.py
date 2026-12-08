"""Read the exact existing private HDFS layout after a controller restart gate."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path,PurePosixPath
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import pyarrow.fs as afs
import pyarrow.parquet as parquet
from a2.config import atomic_json
from experiment import current,core_fingerprint,digest,freeze_harness
from file_formats import logical_digest
from raw_layout import ParquetLayout


def run(args):
    experiment=current(args.experiment).resolve()
    origin=Path(args.origin_layout_report).resolve()
    assert origin.parent.parent==experiment/'layout_checks' and origin.name=='layout_validation.json'
    assert digest(origin)==args.origin_sha256,'Original HDFS layout proof changed'
    previous=json.loads(origin.read_text())
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source and previous['core_sha256']==source
    assert previous['status']=='passed' and previous['candidate']=='hdfs'
    assert previous['business_source_unchanged'] and previous['production_pointer_unchanged']
    assert Path(previous['dataset']).name==previous['dataset']
    dataset=experiment/'datasets'/previous['dataset']
    metadata=json.loads((dataset/'manifest.json').read_text())
    assert digest(dataset/'raw.parquet')==metadata['raw_sha256']==previous['dataset_sha256']
    expected=logical_digest(parquet.read_table(dataset/'raw.parquet'))
    root=PurePosixPath(previous['work_path'])
    assert root.parent==PurePosixPath('/role-benchmark')/experiment.name and '..' not in root.parts
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    name='P2-hdfs-reread-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'layout_checks'/name;target.mkdir(parents=True,exist_ok=False)
    report={'trial_id':name,'status':'running','candidate':'hdfs-recovery-read','core_sha256':source,
        'dataset':previous['dataset'],'dataset_sha256':previous['dataset_sha256'],
        'origin_report_sha256':args.origin_sha256,'work_path':str(root),'harness_sha256':freeze_harness(target),
        'scope':'Fresh client rereads existing HDFS files after host-controlled clean DataNode stop/start; no abrupt in-flight write, HA or replica-loss claim'}
    try:
        config=previous['hdfs']
        filesystem=afs.HadoopFileSystem(config['namenode'],port=config['port'],user='root',replication=1)
        store=ParquetLayout(filesystem,str(root))
        manifest=store.manifest()
        saved=json.loads((origin.parent/'layout_manifest.json').read_text())
        assert manifest==saved,'Persisted HDFS manifest changed across restart'
        table,proof=store.read(verify_bytes=True)
        assert table.num_rows==previous['input_rows'] and logical_digest(table)==expected
        report.update(status='passed',input_rows=table.num_rows,all_bytes_values_nulls_order_preserved=True,
            files_verified=len(proof['opened']),output_logical_sha256=expected)
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        report['finished_at']=datetime.now(timezone.utc).isoformat()
        atomic_json(target/'recovery_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'recovery_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--origin-layout-report',required=True);parser.add_argument('--origin-sha256',required=True)
    run(parser.parse_args())
