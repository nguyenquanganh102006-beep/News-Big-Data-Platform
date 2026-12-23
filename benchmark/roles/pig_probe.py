"""Functional Pig local ETL on frozen raw data; no substitute NLP/matching."""
import argparse
import base64
from collections import Counter
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import pyarrow.parquet as parquet
from a2.config import atomic_json
from experiment import current,core_fingerprint,digest,freeze_harness


def text64(value):
    return 'N' if value is None else 'S'+base64.b64encode(str(value).encode('utf-8')).decode('ascii')


def run(args):
    experiment=current(args.experiment).resolve()
    assert Path(args.dataset).name==args.dataset
    dataset=experiment/'datasets'/args.dataset
    metadata=json.loads((dataset/'manifest.json').read_text())
    assert digest(dataset/'raw.parquet')==metadata['raw_sha256']
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    jar=Path(os.environ['ROLE_PIG_JAR']).resolve()
    assert jar.is_relative_to(experiment.parent/'tools')
    build=json.loads((jar.parent/'build.json').read_text())
    assert build['status']=='passed' and build['engine']=='pig' and digest(jar)==build['jar_sha256']
    rows=parquet.read_table(dataset/'raw.parquet').to_pylist()
    name='P1-pig-etl-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    work=Path('/work')/experiment.name/name;work.mkdir(parents=True,exist_ok=False)
    artifact=experiment/'utility_checks'/name;artifact.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    report={'id':name,'status':'running','engine':'pig','core_sha256':source,
        'dataset':args.dataset,'dataset_sha256':metadata['raw_sha256'],'input_rows':len(rows),
        'jar_sha256':build['jar_sha256'],'pig_version':'0.18.0','hadoop_version':'3.5.0','java_target':17,
        'scope':'Actual Pig local ORDER and GROUP/COUNT over source-tagged Base64 raw JSON records; no NLP, HDFS/YARN, native-language parsing or performance-selection claim',
        'payload_encoding':'UTF-8 JSON -> Base64 to preserve tabs/newlines/Unicode and null/empty; Python verifies every decoded raw value',
        'work_path':str(work),'harness_sha256':freeze_harness(artifact)}
    atomic_json(artifact/'utility_validation.json',report)
    try:
        input_path=work/'input.tsv'
        with input_path.open('w',encoding='ascii',newline='\n') as stream:
            for ordinal,row in enumerate(rows):
                payload=base64.b64encode(json.dumps(row,ensure_ascii=False,separators=(',',':')).encode('utf-8')).decode('ascii')
                stream.write(str(ordinal)+'\t'+payload+'\t'+text64(row.get('source'))+'\n')
        restored=work/'restored';counts=work/'counts'
        logging=work/'pig-log4j.properties'
        logging.write_text('log4j.rootLogger=INFO,console\n'
                           'log4j.appender.console=org.apache.log4j.ConsoleAppender\n'
                           'log4j.appender.console.layout=org.apache.log4j.PatternLayout\n'
                           'log4j.appender.console.layout.ConversionPattern=%p %c %m%n\n',encoding='ascii')
        with (artifact/'pig.log').open('w',encoding='utf-8') as log:
            completed=subprocess.run(['java','-Xmx1536m','-Dlog4j.configuration='+logging.as_uri(),
                                      '-jar',str(jar),str(input_path),str(restored),str(counts)],
                cwd=work,stdout=log,stderr=subprocess.STDOUT)
        report['exit_code']=completed.returncode
        assert completed.returncode==0,'Pig local execution failed; inspect pig.log'
        assert 'ROLE_PIG_ETL_COMPLETE' in (artifact/'pig.log').read_text(encoding='utf-8')
        actual={}
        for file in sorted(restored.glob('part-*')):
            with file.open(encoding='utf-8') as stream:
                for line in stream:
                    ordinal,payload,source_tag=line.rstrip('\n').split('\t')
                    ordinal=int(ordinal)
                    assert 0<=ordinal<len(rows) and ordinal not in actual,'Lost or duplicate Pig row ordinal'
                    value=json.loads(base64.b64decode(payload,validate=True).decode('utf-8'))
                    assert value==rows[ordinal] and source_tag==text64(rows[ordinal].get('source'))
                    actual[ordinal]=value
        assert len(actual)==len(rows),'Pig ETL dropped raw rows'
        groups={}
        for file in sorted(counts.glob('part-*')):
            with file.open(encoding='utf-8') as stream:
                for line in stream:
                    key,count=line.rstrip('\n').split('\t')
                    assert key not in groups,'Duplicate source aggregate'
                    groups[key]=int(count)
        assert groups==dict(Counter(text64(row.get('source')) for row in rows))
        report.update(status='passed',output_rows=len(actual),source_groups=len(groups),all_raw_values_preserved=True,
            source_counts_verified=True,output_files=[{'name':str(file.relative_to(work)),'sha256':digest(file)}
                for folder in (restored,counts) for file in sorted(folder.glob('part-*'))])
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        report['finished_at']=datetime.now(timezone.utc).isoformat()
        atomic_json(artifact/'utility_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(artifact/'utility_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--dataset',default='W0-500-s20261201-dated-v1')
    run(parser.parse_args())
