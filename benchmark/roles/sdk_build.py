"""Build additional Java bridges only after the measured queues are idle."""
import argparse
import json
from pathlib import Path

import psutil

from build_java import run as build
from experiment import current


def run(args):
    experiment=current(args.experiment)
    ancestors={process.pid for process in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        try:state=json.loads(marker.read_text(encoding='utf-8'))
        except (ValueError,OSError):continue
        # The experiment also retains JSON arrays of past dispatch records.
        if not isinstance(state,dict):continue
        pid=state.get('pid')
        if not pid or not state.get('pid_creation') or not psutil.pid_exists(pid):continue
        try:
            process=psutil.Process(pid)
            if process.create_time()!=state['pid_creation']:continue
            command=' '.join(process.cmdline()).replace('\\','/')
            if 'benchmark/roles/gate_queue.py' in command and pid not in ancestors:
                raise RuntimeError('Measured queue remains live: '+str(marker))
        except psutil.NoSuchProcess:continue
    build(args)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True)
    parser.add_argument('--engine',choices=['storm','kafkastreams'],required=True)
    parser.add_argument('--image',default='maven:3.9.9-eclipse-temurin-17')
    run(parser.parse_args())
