"""Build the pinned Flink bridge outside measured trials; retain build evidence."""
import argparse
from datetime import datetime,timezone
import hashlib,json
from pathlib import Path
import subprocess,sys,time
import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,digest


def run(args):
    experiment=current(args.experiment).resolve()
    for name in ('p0_queue.json','post_baseline.json','resumed_capacity.json','capacity_finish.json'):
        marker=experiment/name
        if marker.exists():
            state=json.loads(marker.read_text())
            if state.get('pid') and psutil.pid_exists(state['pid']):
                process=psutil.Process(state['pid'])
                if state.get('pid_creation') and process.create_time()!=state['pid_creation']:
                    continue  # Windows may recycle an old controller PID.
                command=' '.join(process.cmdline()).replace('\\','/')
                expected={'p0_queue.json':'p0_queue.py','post_baseline.json':'post_baseline.py',
                          'resumed_capacity.json':'resume_capacity.py','capacity_finish.json':'finish_capacity.py'}[name]
                if 'benchmark/roles/'+expected in command:
                    raise RuntimeError(f'Do not build while the measured queue is active: {name}')
    active=subprocess.check_output(['docker','ps','--filter','name=news-role-benchmark-worker','--format','{{.Names}}'],text=True).strip()
    assert not active,'A benchmark worker is still live'
    source=Path(__file__).parent/('java' if args.engine=='flink' else 'java_'+args.engine)
    files=sorted([source/'pom.xml',*source.glob('src/**/*.java')])
    hashes={str(path.relative_to(source)):digest(path) for path in files}
    fingerprint=hashlib.sha256(json.dumps(hashes,sort_keys=True).encode()).hexdigest()
    build_id=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+fingerprint[:12]
    container_name='news-role-benchmark-build-'+build_id
    target=experiment.parent/'tools'/build_id;target.mkdir(parents=True,exist_ok=False)
    artifact=args.engine+'-row-processor'
    report={'status':'running','engine':args.engine,'container_name':container_name,'source_sha256':fingerprint,'source_files':hashes,
            'image':args.image,'scope':'Build/install time, not processor performance'}
    atomic_json(target/'build.json',report)
    script=f'''mkdir -p /build/{build_id}
cp -R /source/. /build/{build_id}/
mvn -B -f /build/{build_id}/pom.xml -DskipTests package
cp /build/{build_id}/target/{artifact}-1.0.0.jar /output/{artifact}.jar
'''
    command=['docker','run','--rm','--name',container_name,'--cpus','2','--memory','2g',
             '--mount',f'type=bind,source={source.resolve()},target=/source,readonly',
             '--mount',f'type=bind,source={target.resolve()},target=/output',
             '--mount','type=volume,source=news-role-java-build,target=/build',
             '--mount','type=volume,source=news-role-maven-cache,target=/root/.m2',
             args.image,'sh','-ec',script]
    started=time.perf_counter()
    with (target/'build.log').open('w',encoding='utf-8') as output:
        result=subprocess.run(command,cwd=ROOT,stdout=output,stderr=subprocess.STDOUT)
    report.update(status='passed' if result.returncode==0 else 'failed',exit_code=result.returncode,
                  build_seconds=time.perf_counter()-started)
    assert hashes=={str(path.relative_to(source)):digest(path) for path in files},'Build source changed'
    if result.returncode==0:
        jar=target/(artifact+'.jar')
        report.update(jar=str(jar),jar_sha256=digest(jar),jar_bytes=jar.stat().st_size)
    atomic_json(target/'build.json',report)
    print(json.dumps(report),flush=True)
    assert result.returncode==0,f'Build failed; inspect {target}'


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment');parser.add_argument('--image',default='maven:3.9.9-eclipse-temurin-17')
    parser.add_argument('--engine',choices=['flink','hadoop'],default='flink')
    run(parser.parse_args())
