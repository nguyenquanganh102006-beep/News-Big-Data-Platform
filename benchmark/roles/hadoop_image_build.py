"""Build a separate Hadoop/libhdfs/Avro image outside all measured workers."""
import argparse
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,digest

BASE='news-role-worker:roles-v1'
EXPECTED_BASE='sha256:d19ad2290696b69c5d8309f8066ecc147e73c67d1e2d5802e63e126498caf395'
IMAGE='news-role-worker:roles-hdfs-v1'


def run(args):
    experiment=current(args.experiment).resolve()
    ancestors={process.pid for process in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        state=json.loads(marker.read_text())
        if not isinstance(state,dict) or not state.get('pid_creation'):continue
        try:
            process=psutil.Process(state['pid'])
            if process.create_time()==state['pid_creation'] and process.pid not in ancestors:
                command=' '.join(process.cmdline()).replace('\\','/')
                if 'benchmark/roles/gate_queue.py' in command:raise RuntimeError('A measured queue remains live')
        except psutil.NoSuchProcess:pass
    assert not subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
    assert shutil.disk_usage(experiment).free>=10*1024**3,'Preserve at least 10 GiB physical host free before Hadoop image build'
    base=subprocess.check_output(['docker','image','inspect',BASE,'--format','{{.Id}}'],text=True).strip()
    assert base==EXPECTED_BASE,'Baseline image changed; audit before building a new environment'
    source=Path(__file__).parent
    files=[source/'Dockerfile.hadoop',*sorted((source/'hdfs').glob('*'))]
    hashes={str(file.relative_to(source)):digest(file) for file in files if file.is_file()}
    signature=hashlib.sha256(json.dumps(hashes,sort_keys=True).encode()).hexdigest()
    target=experiment.parent/'tools'/('hadoop-image-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+signature[:10])
    target.mkdir(parents=True,exist_ok=False)
    report={'status':'running','engine':'hadoop-image','image':IMAGE,'base_image':BASE,'base_image_id':base,
            'source_sha256':signature,'source_files':hashes,'scope':'Installation/build only, excluded from all measured trial timings'}
    atomic_json(target/'image_build.json',report)
    with (target/'build.log').open('w',encoding='utf-8') as output:
        completed=subprocess.run(['docker','build','--build-arg','BASE_IMAGE='+BASE,'--tag',IMAGE,
            '--file','benchmark/roles/Dockerfile.hadoop','.'],cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
    report.update(status='passed' if completed.returncode==0 else 'failed',exit_code=completed.returncode)
    assert hashes=={str(file.relative_to(source)):digest(file) for file in files if file.is_file()}
    assert subprocess.check_output(['docker','image','inspect',BASE,'--format','{{.Id}}'],text=True).strip()==base
    if completed.returncode==0:
        report['image_id']=subprocess.check_output(['docker','image','inspect',IMAGE,'--format','{{.Id}}'],text=True).strip()
        report['packages']=subprocess.check_output(['docker','run','--rm','--entrypoint','python',IMAGE,'-c',
            'import fastavro,pyarrow,json,os; print(json.dumps(dict(fastavro=fastavro.__version__,pyarrow=pyarrow.__version__,java_home=os.environ.get("JAVA_HOME"),hadoop_home=os.environ.get("HADOOP_HOME"))))'],text=True).strip()
    atomic_json(target/'image_build.json',report)
    print(json.dumps(report),flush=True)
    assert completed.returncode==0,'Hadoop image build failed; inspect '+str(target/'build.log')


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
