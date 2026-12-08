"""Functional YARN MapReduce word-count gate. Not accident NLP performance."""
import argparse
from collections import Counter
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.request
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
import pyarrow.fs as afs
from a2.config import atomic_json
from experiment import current,core_fingerprint,digest,freeze_harness


def get(path):
    request=urllib.request.Request('http://resourcemanager:8088/ws/v1/cluster/'+path,headers={'Accept':'application/json'})
    with urllib.request.urlopen(request,timeout=10) as response:
        return json.load(response)


def run(args):
    experiment=current(args.experiment)
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    name='P1-yarn-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'utility_checks'/name;target.mkdir(parents=True,exist_ok=False)
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    fixture='tai nạn giao thông\nroad crash road\ntai nạn\n'
    root='/role-benchmark/'+experiment.name+'/'+name
    report={'id':name,'status':'running','engine':'yarn','core_sha256':source,
        'scope':'Actual HDFS input/output and scheduled YARN MapReduce example; no accident NLP, distributed matching, throughput or cluster HA claim',
        'fixture':fixture,'expected_word_counts':dict(Counter(fixture.split())),
        'harness_sha256':freeze_harness(target)}
    try:
        deadline=time.monotonic()+180
        while True:
            metrics=get('metrics')
            if metrics['clusterMetrics']['activeNodes']>=1:break
            if time.monotonic()>deadline:raise RuntimeError('No active YARN node registered')
            time.sleep(1)
        filesystem=afs.HadoopFileSystem('namenode',8020,user='root',replication=1)
        filesystem.create_dir(root+'/input',recursive=True)
        with filesystem.open_output_stream(root+'/input/fixture.txt') as stream:stream.write(fixture.encode('utf-8'))
        jars=list((Path(os.environ['HADOOP_HOME'])/'share/hadoop/mapreduce').glob('hadoop-mapreduce-examples-*.jar'))
        assert len(jars)==1
        command=['hadoop','jar',str(jars[0]),'wordcount','hdfs://namenode:8020'+root+'/input','hdfs://namenode:8020'+root+'/output']
        report['command']=command;report['examples_jar_sha256']=digest(jars[0])
        with (target/'command.log').open('w',encoding='utf-8') as log:
            completed=subprocess.run(command,stdout=log,stderr=subprocess.STDOUT,timeout=600)
        assert completed.returncode==0,'YARN job failed; inspect command.log'
        log=(target/'command.log').read_text(encoding='utf-8')
        applications=set(re.findall(r'application_\d+_\d+',log))
        assert len(applications)==1,'Missing or ambiguous actual YARN application ID'
        application=get('apps/'+applications.pop())['app']
        assert application['state']=='FINISHED' and application['finalStatus']=='SUCCEEDED'
        assert application['applicationType']=='MAPREDUCE'
        nodes=get('nodes')['nodes']['node']
        assert any(node['state']=='RUNNING' and node['nodeHostName']=='nodemanager' for node in nodes)
        counts={}
        for info in filesystem.get_file_info(afs.FileSelector(root+'/output',recursive=False)):
            if not Path(info.path).name.startswith('part-r-'):continue
            with filesystem.open_input_file(info.path) as stream:
                for line in stream.read().decode('utf-8').splitlines():
                    word,count=line.rsplit('\t',1)
                    assert word not in counts;counts[word]=int(count)
        assert counts==dict(Counter(fixture.split())),counts
        atomic_json(target/'application.json',application);atomic_json(target/'nodes.json',nodes)
        report.update(status='passed',application_id=application['id'],actual_word_counts=counts,
                      hdfs_root=root,active_nodes=metrics['clusterMetrics']['activeNodes'])
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        atomic_json(target/'utility_validation.json',report)
        print(json.dumps({'id':name,'status':report['status']}),flush=True)
    assert report['status']=='passed'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
