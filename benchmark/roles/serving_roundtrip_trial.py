"""Actual full-Gold fact roundtrip gate before P3 backend measurements."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import platform
import sys
import time
from types import SimpleNamespace
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest,freeze_harness
import prepare_serving_fixture
from serving_duckdb import restore


def run(args):
    experiment=current(args.experiment).resolve()
    if Path(args.origin).name!=args.origin:raise ValueError('Origin must be an isolated trial ID')
    trial=experiment/'runs'/args.origin
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    primary=load_checked(trial,source)
    archive_meta=json.loads((trial/'artifact_archive.json').read_text())
    archive=(experiment/archive_meta['archive_relative_to_experiment']).resolve()
    assert archive.parent==experiment/'exports' and archive.name==trial.name+'.evidence.zip'
    assert digest(archive)==archive_meta['sha256'],'Origin archive changed'
    fixture=experiment/'serving_fixtures'/args.origin
    if not fixture.exists():prepare_serving_fixture.run(SimpleNamespace(trial=str(trial)))
    origin=json.loads((fixture/'fixture_validation.json').read_text())
    assert origin['status']=='passed' and origin['core_sha256']==source
    assert origin['origin_trial']==str(trial)
    assert origin['dataset_sha256']==primary['dataset_sha256']
    assert origin['primary_archive_sha256']==archive_meta['sha256']
    pointer=ROOT/'data_artifacts/dashboard_current.json';pointer_sha=digest(pointer)
    name='P3-fact-roundtrip-'+datetime.now(timezone.utc).strftime('%H%M%S')+'-'+uuid4().hex[:6]
    target=experiment/'serving_checks'/name;target.mkdir(parents=True,exist_ok=False)
    report={'trial_id':name,'status':'running','candidate':'duckdb-logical-fact-control',
        'core_sha256':source,'dataset_sha256':primary['dataset_sha256'],
        'origin_trial':str(trial),'origin_archive_sha256':archive_meta['sha256'],
        'fixture_validation_sha256':digest(fixture/'fixture_validation.json'),
        'scope':'All Gold columns/rows from checked trial, both modes; materialized views, no constraints/writer/W6 or performance ranking claim',
        'runtime':{'python':sys.version,'platform':platform.platform()},
        'harness_sha256':freeze_harness(target),'modes':{}}
    atomic_json(target/'roundtrip_validation.json',report)
    try:
        for mode in ('canonical','provisional'):
            directory=fixture/mode
            assert digest(directory/'manifest.json')==origin['modes'][mode]['manifest_sha256']
            manifest=json.loads((directory/'manifest.json').read_text())
            assert manifest['namespace']==mode+'_'
            assert manifest['source_sha256']==digest(trial/(mode+'.duckdb'))
            started=time.perf_counter()
            value=restore(directory,target/(mode+'.duckdb'))
            assert value['status']=='passed'
            report['modes'][mode]={**value,'import_and_validation_seconds':time.perf_counter()-started,
                'manifest_sha256':digest(directory/'manifest.json')}
            atomic_json(target/'roundtrip_validation.json',report)
        report['status']='passed'
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['business_source_unchanged']=core_fingerprint()==source
        report['production_pointer_unchanged']=digest(pointer)==pointer_sha
        if not report['business_source_unchanged'] or not report['production_pointer_unchanged']:report['status']='invalid'
        report['finished_at']=datetime.now(timezone.utc).isoformat()
        atomic_json(target/'roundtrip_validation.json',report)
    assert report['status']=='passed'
    print(json.dumps({'report':str(target/'roundtrip_validation.json'),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment',required=True)
    parser.add_argument('--origin',required=True)
    run(parser.parse_args())
