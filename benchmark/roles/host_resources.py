"""Observe own worker/broker counters while an actual capacity owner is live.

Samples include setup/export/validation and may bracket each container rather
than the precise inner timer. Never silently merge them into measured CPU.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from docker_resources import Engine
from experiment import current,digest


def run(args):
    experiment=current(args.experiment).resolve()
    owner=psutil.Process(args.observed_owner)
    owner_command=' '.join(owner.cmdline()).replace('\\','/')
    assert any(name in owner_command for name in ('benchmark/roles/post_baseline.py','benchmark/roles/resume_capacity.py','benchmark/roles/finish_capacity.py','benchmark/roles/gate_queue.py'))
    birth=owner.create_time()
    if 'gate_queue.py' in owner_command:
        assert args.queue_state, 'Select the exact state file for this generic queue'
        selected=(experiment/args.queue_state).resolve()
        assert selected.parent==experiment
        queue=json.loads(selected.read_text())
        assert queue['pid']==owner.pid and queue['pid_creation']==birth
    directory=experiment/'resource_observations'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    directory.mkdir(parents=True)
    report={'phase':'observing','pid':psutil.Process().pid,'owner':owner.pid,'owner_creation':birth,
            'interval_seconds':args.interval,'samples':0,'errors':[],
            'source_sha256':{name:digest(Path(__file__).with_name(name)) for name in ('host_resources.py','docker_resources.py')},
            'service_scope':'All running containers labeled com.docker.compose.project=news-role-benchmark; excludes other projects',
            'scope':'Read-only Docker API cumulative CPU/memory/network/block-I/O samples. Already-running containers have incomplete coverage; future container lifecycles may be bracketed. Includes setup/export/validators; not identical to inner processing timers. Memory working-set peaks are sampled, not exact peaks.'}
    atomic_json(directory/'observation.json',report)
    engine=Engine()
    report['transport_retries']=engine.transport_errors
    known={}
    try:
        with (directory/'samples.jsonl').open('w',encoding='utf-8') as stream:
            while owner.is_running() and owner.create_time()==birth:
                started=time.monotonic()
                try:workers=engine.containers()
                except Exception as error:
                    report['errors'].append({'at':time.time(),'stage':'list_workers','error':repr(error)})
                    atomic_json(directory/'observation.json',report)
                    time.sleep(args.interval)
                    continue
                containers=[row['Id'] for row in workers]
                for worker in workers:
                    if worker['Id'] not in known:
                        try:inspection=engine.get('/v1.49/containers/'+worker['Id']+'/json')
                        except Exception as error:
                            report['errors'].append({'at':time.time(),'stage':'inspect_worker','container':worker['Id'],'error':repr(error)})
                            continue
                        known[worker['Id']]={'name':inspection['Name'],'command':inspection['Config']['Cmd'],
                                             'image':inspection['Config']['Image'],'started_at':inspection['State']['StartedAt'],
                                             'image_id':inspection['Image'],
                                             'memory_limit':inspection['HostConfig']['Memory'],
                                             'nano_cpus':inspection['HostConfig']['NanoCpus']}
                        atomic_json(directory/'containers.json',known)
                record={'observed_at':time.time(),'containers':[],
                        'host_available_bytes':psutil.virtual_memory().available,
                        'host_cpu_percent':psutil.cpu_percent()}
                for container in containers:
                    try:record['containers'].append(engine.stats(container))
                    except Exception as error:
                        report['errors'].append({'at':time.time(),'container':container,'error':repr(error)})
                stream.write(json.dumps(record)+'\n');stream.flush()
                report['samples']+=1
                if report['samples']%30==0:atomic_json(directory/'observation.json',report)
                time.sleep(max(.05,args.interval-(time.monotonic()-started)))
        report['phase']='observed_owner_exited'
        owner_state=(args.queue_state if 'gate_queue.py' in owner_command else
                     'capacity_finish.json' if 'finish_capacity.py' in owner_command else
                     'resumed_capacity.json' if 'resume_capacity.py' in owner_command else 'post_baseline.json')
        report['controller_phase_recorded']=json.loads((experiment/owner_state).read_text()).get('phase')
    except BaseException as error:
        report.update(phase='observer_failed',error=repr(error));raise
    finally:
        report['finished_at']=datetime.now(timezone.utc).isoformat()
        atomic_json(directory/'observation.json',report)
        print(json.dumps({'phase':report['phase'],'path':str(directory),'samples':report['samples']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True)
    parser.add_argument('--observed-owner',type=int,required=True)
    parser.add_argument('--interval',type=float,default=2)
    parser.add_argument('--queue-state')
    args=parser.parse_args()
    if args.interval<1:parser.error('interval must be at least one second')
    run(args)
