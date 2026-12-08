"""Prepare full P3 facts from a checked private trial, outside all measurements."""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import zipfile

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from checked_trial import load_checked
from experiment import HOME,core_fingerprint,digest
from serving_snapshot import export_duckdb


def run(args):
    trial=Path(args.trial).resolve()
    assert trial.is_relative_to(HOME.resolve()) and trial.parent.name=='runs'
    experiment=trial.parents[1]
    result=load_checked(trial,core_fingerprint())
    meta=json.loads((trial/'artifact_archive.json').read_text())
    archive=(experiment/meta['archive_relative_to_experiment']).resolve()
    assert archive.parent==experiment/'exports' and archive.name==trial.name+'.evidence.zip'
    assert digest(archive)==meta['sha256'],'Primary artifact archive changed'
    destination=experiment/'serving_fixtures'/trial.name
    assert not destination.exists(),'Keep existing serving fixture immutable'
    modes={}
    with zipfile.ZipFile(archive) as bundle:
        for mode,prefix in (('canonical','canonical_'),('provisional','provisional_')):
            name=mode+'.duckdb';checksum=hashlib.sha256()
            with bundle.open(name) as stream:
                for block in iter(lambda:stream.read(1024*1024),b''):checksum.update(block)
            assert digest(trial/name)==checksum.hexdigest(),'Serving source no longer matches primary archive'
            modes[mode]=export_duckdb(trial/name,destination/mode,prefix)
    report={'status':'passed','origin_trial':str(trial),'core_sha256':result['core_sha256'],
        'dataset_sha256':result['dataset_sha256'],'primary_archive_sha256':meta['sha256'],
        'scope':'All typed post-trial Gold base/view facts; no target backend tested and no performance winner',
        'modes':{mode:{'manifest_sha256':digest(destination/mode/'manifest.json'),
                      'objects':{item['name']:item['rows'] for item in manifest['objects']}}
                 for mode,manifest in modes.items()}}
    atomic_json(destination/'fixture_validation.json',report)
    print(json.dumps({'fixture':str(destination),'status':report['status']}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('trial')
    run(parser.parse_args())
