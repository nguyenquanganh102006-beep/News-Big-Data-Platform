"""Reclaim ONLY verified benchmark scratch on the Linux /work volume.

The complete primary archive and hydrated host evidence remain. Failed trials
are never released. Run between trials, after all four post-validation gates.
"""
import json
import os
from pathlib import Path
import re
import shutil
import sys

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import sha256


def bounded_directory(parent,target):
    parent=Path(parent).resolve()
    target=Path(target)
    assert not target.is_symlink(), 'Do not release a symlink'
    resolved=target.resolve()
    assert resolved.parent==parent and resolved!=parent, 'Release target escaped its exact parent'
    return resolved


def release(trial):
    assert os.name=='posix', 'Scratch release runs only in the Linux worker'
    trial=Path(trial).resolve()
    home=(ROOT/'data_artifacts/architecture_benchmark').resolve()
    assert trial.is_relative_to(home) and trial.parent.name=='runs'
    experiment=trial.parents[1]
    result=json.loads((trial/'result.json').read_text())
    assert result['trial_id']==trial.name and re.fullmatch(r'[A-Za-z0-9_-]+',trial.name)
    assert result['status']=='passed' and result['business_source_unchanged'] and result['production_pointer_unchanged']
    validation=json.loads((trial/'worker_validation.json').read_text())
    assert validation['passed'] and {row['name'] for row in validation['checks']}=={'reference','serving','ui','gold'}
    for row in validation['checks']:
        path=(trial/row['report']).resolve()
        assert path.parent==trial and sha256(path)==row['sha256']
        assert json.loads(path.read_text())['passed']
    archive_meta=json.loads((trial/'artifact_archive.json').read_text())
    archive=(experiment/archive_meta['archive_relative_to_experiment']).resolve()
    assert archive.parent==experiment/'exports' and archive.name==trial.name+'.evidence.zip'
    assert sha256(archive)==archive_meta['sha256']
    assert json.loads((trial/'artifact_hydrated.json').read_text())['sha256']==archive_meta['sha256']
    marker=trial/'scratch_release.json'
    if marker.exists():
        old=json.loads(marker.read_text())
        assert old['archive_sha256']==archive_meta['sha256'] and old['complete']
        return old
    work=Path('/work')/experiment.name
    assert work.resolve().parent==Path('/work') and re.fullmatch(r'[A-Za-z0-9_-]+',experiment.name)
    primary=bounded_directory(work,work/trial.name)
    assert sha256(primary/'result.json')==sha256(trial/'result.json')
    assert sha256(primary/'silver/catalog.parquet')==sha256(trial/'silver/catalog.parquet')
    direct=bounded_directory(work/'direct_references',work/'direct_references'/trial.name)
    assert sha256(direct/'catalog.parquet')==sha256(trial/'direct_reference/catalog.parquet')
    gold=json.loads((trial/'gold_reference_validation.json').read_text())
    gold_path=bounded_directory(work/'gold_checks',Path(gold['work']))
    assert re.fullmatch(r'[0-9a-f]{32}',gold_path.name)
    assert json.loads((gold_path/'full_silver_validation.json').read_text())['passed']
    native_archive=bounded_directory(work,primary.with_suffix('.evidence.zip'))
    assert sha256(native_archive)==archive_meta['sha256']
    targets=[primary,direct,gold_path]
    inventory=[]
    for directory in targets:
        assert directory.is_relative_to(work.resolve()), 'Scratch target escaped the experiment volume root'
        assert directory.is_dir()
        files=[]
        for path in directory.rglob('*'):
            assert not path.is_symlink() and path.resolve().is_relative_to(directory)
            if path.is_file():files.append(path)
        inventory.append({'path':str(directory),'files':len(files),'bytes':sum(path.stat().st_size for path in files)})
    proof={'complete':False,'archive_sha256':archive_meta['sha256'],'targets':inventory,
           'native_archive_bytes':native_archive.stat().st_size,
           'reference_gold_sha256':{name:sha256(gold_path/name) for name in ('canonical.duckdb','provisional.duckdb')},
           'scope':'Only validated Linux benchmark scratch released; complete primary archive, hydrated evidence and independent reference catalog retained; production data untouched'}
    # Persist the precise allowlisted targets before any removal.
    atomic_json(marker,proof)
    for directory in targets:shutil.rmtree(directory)
    native_archive.unlink()
    proof['complete']=True
    atomic_json(marker,proof)
    return proof
