"""Actual Linux supervision gate with an owned detached child; no NLP timing."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import sys
from uuid import uuid4

sys.path[:0]=[str(Path(__file__).resolve().parents[2]/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import current,core_fingerprint
from process_tree import run_supervised,stop_owned_group


def run(args):
    experiment=current(args.experiment)
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    target=experiment/'maintenance_checks'/('process-tree-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6])
    target.mkdir(parents=True,exist_ok=False)
    code='''import os,subprocess,sys,time
child=subprocess.Popen([sys.executable,'-c','import os,time;os.setsid();time.sleep(60)'])
print(child.pid,flush=True)
time.sleep(1)
os._exit(75)
'''
    report={'status':'running','core_sha256':source,'scope':'Actual Linux parent abrupt exit and cleanup of its observed detached child; not a processor benchmark'}
    try:
        with (target/'process.log').open('w') as log:
            result,proof=run_supervised([sys.executable,'-c',code],log,timeout=10)
        child_pid=int((target/'process.log').read_text().strip())
        assert result==75 and child_pid in {row['pid'] for row in proof['observed_descendants']}
        assert not proof['remaining_observed_descendants'] and not proof['remaining_live_members']
        import os
        try:stop_owned_group(os.getpgrp())
        except ValueError:own_group_refused=True
        else:own_group_refused=False
        assert own_group_refused
        report.update(status='passed',proof=proof,own_process_group_refused=True)
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        atomic_json(target/'maintenance_validation.json',report)
        print(json.dumps(report),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    run(parser.parse_args())
