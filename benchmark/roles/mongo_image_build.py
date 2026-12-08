"""Build a separate pinned PyMongo image only when measured workers are idle."""
import argparse
from datetime import datetime,timezone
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
from hadoop_image_build import BASE,EXPECTED_BASE

IMAGE='news-role-worker:roles-mongo-v1'


def image_id(name):
    return subprocess.check_output(['docker','image','inspect',name,'--format','{{.Id}}'],text=True).strip()


def run(args):
    experiment=current(args.experiment).resolve()
    ancestors={process.pid for process in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        value=json.loads(marker.read_text())
        if not isinstance(value,dict) or not value.get('pid_creation'):continue
        try:
            process=psutil.Process(value['pid'])
            if process.pid not in ancestors and process.create_time()==value['pid_creation']:
                if 'benchmark/roles/gate_queue.py' in ' '.join(process.cmdline()).replace('\\','/'):
                    raise RuntimeError('Another measured queue remains live')
        except psutil.NoSuchProcess:pass
    assert not subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
    assert shutil.disk_usage(experiment).free>=10*1024**3
    assert image_id(BASE)==EXPECTED_BASE
    dockerfile=ROOT/'benchmark/roles/Dockerfile.mongo';signature=digest(dockerfile)
    target=experiment.parent/'tools'/('mongo-image-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+signature[:10])
    target.mkdir(parents=True,exist_ok=False)
    shutil.copy2(dockerfile,target/dockerfile.name)
    report={'status':'running','engine':'mongo-image','image':IMAGE,'base_image':BASE,
        'base_image_id':EXPECTED_BASE,'dockerfile_sha256':signature,
        'scope':'Driver installation/build only; not a measured workload or MongoDB service test'}
    atomic_json(target/'image_build.json',report)
    try:
        with (target/'build.log').open('w',encoding='utf-8') as output:
            code=subprocess.run(['docker','build','--build-arg','BASE_IMAGE='+BASE,'--tag',IMAGE,
                '--file','benchmark/roles/Dockerfile.mongo','.'],cwd=ROOT,stdout=output,stderr=subprocess.STDOUT).returncode
        report['exit_code']=code
        assert code==0,'Mongo worker image build failed'
        assert digest(dockerfile)==signature and image_id(BASE)==EXPECTED_BASE
        report['image_id']=image_id(IMAGE)
        probe='import json,pymongo,dns,duckdb,polars; print(json.dumps(dict(pymongo=pymongo.__version__,dnspython=dns.__version__,duckdb=duckdb.__version__,polars=polars.__version__)))'
        packages=json.loads(subprocess.check_output(['docker','run','--rm','--entrypoint','python',IMAGE,'-c',probe],text=True))
        assert packages=={'pymongo':'4.11.3','dnspython':'2.7.0','duckdb':'1.5.6','polars':'2.0.0'}
        report.update(status='passed',packages=packages)
    except BaseException as error:
        report.update(status='failed',error=repr(error));raise
    finally:
        report['baseline_image_unchanged']=image_id(BASE)==EXPECTED_BASE
        if not report['baseline_image_unchanged']:report['status']='invalid'
        atomic_json(target/'image_build.json',report)
    print(json.dumps({'report':str(target/'image_build.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
