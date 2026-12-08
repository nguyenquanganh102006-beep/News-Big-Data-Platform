"""Idle-only removal of verified, archive-backed host benchmark journal copies.

Never removes archives, Gold, Silver, Bronze, failed attempts or unvalidated
trials. Hydration is invalidated first so the original archive can restore the
copy. Default invocation only lists candidates; --apply explicitly performs it.
"""
import argparse
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4
import zipfile

import psutil

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import native_path
from checked_trial import load_checked
from experiment import current,core_fingerprint,digest


def evict_trial(experiment,trial,source):
    experiment=Path(experiment).resolve();trial=Path(trial).resolve()
    assert trial.parent==experiment/'runs','Only immediate private benchmark trials are eligible'
    load_checked(trial,source)
    proof=json.loads((trial/'worker_validation.json').read_text())
    assert proof.get('scratch_release',{}).get('complete') is True,'Scratch release must already be verified'
    journal=trial/'journal.duckdb'
    assert not journal.is_symlink() and journal.resolve().parent==trial and journal.is_file()
    metadata=json.loads((trial/'artifact_archive.json').read_text())
    archive=(experiment/metadata['archive_relative_to_experiment']).resolve()
    assert archive.parent==experiment/'exports' and archive.name==trial.name+'.evidence.zip'
    assert digest(archive)==metadata['sha256'],'Keep changed or incomplete archive copies untouched'
    hydrated=trial/'artifact_hydrated.json'
    assert json.loads(hydrated.read_text())['sha256']==metadata['sha256']
    checksum=hashlib.sha256()
    with zipfile.ZipFile(archive) as bundle:
        entries=[item for item in bundle.infolist() if item.filename=='journal.duckdb']
        assert len(entries)==1 and not entries[0].is_dir()
        assert entries[0].file_size==journal.stat().st_size
        with bundle.open(entries[0]) as stream:
            for block in iter(lambda:stream.read(1024*1024),b''):checksum.update(block)
    assert digest(journal)==checksum.hexdigest(),'Host journal differs from retained archive'
    token=uuid4().hex
    record=trial/('journal_copy_eviction_'+token+'.json')
    saved=trial/('artifact_hydrated_before_eviction_'+token+'.json')
    report={'status':'prepared','trial':str(trial),'file':'journal.duckdb','bytes':journal.stat().st_size,
        'sha256':checksum.hexdigest(),'archive_sha256':metadata['sha256'],
        'archive_relative_to_experiment':metadata['archive_relative_to_experiment'],
        'hydration_marker_backup':saved.name,'restore':'hydrate_evidence(trial)',
        'scope':'Only duplicate host benchmark journal removed; complete archive and all other evidence retained'}
    atomic_json(native_path(record),report)
    # If interrupted here, an absent marker forces full verified rehydration;
    # a marker claiming complete hydration must never survive a removed copy.
    native_path(hydrated).rename(native_path(saved))
    try:
        native_path(journal).unlink()
        report['status']='evicted_restorable_copy'
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(native_path(record),report)
    return report


def require_idle(experiment):
    ancestors={item.pid for item in psutil.Process().parents()}
    for marker in experiment.glob('*.json'):
        value=json.loads(marker.read_text())
        if not isinstance(value,dict) or not value.get('pid_creation'):continue
        try:
            process=psutil.Process(value['pid'])
            if process.pid not in ancestors and process.create_time()==value['pid_creation']:
                command=' '.join(process.cmdline()).replace('\\','/')
                owners=('gate_queue.py','after_queue.py','p0_queue.py','post_baseline.py','resume_capacity.py','finish_capacity.py')
                if any('benchmark/roles/'+name in command for name in owners):
                    raise RuntimeError('Queue or deferred continuation is live; maintenance refused')
        except psutil.NoSuchProcess:pass
    for prefix in ('news-role-benchmark-worker','news-role-benchmark-build-'):
        assert not subprocess.check_output(['docker','ps','--filter','name='+prefix,'--format','{{.Names}}'],text=True).strip(), 'Worker/build remains live'


def run(args):
    experiment=current(args.experiment).resolve();require_idle(experiment)
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    candidates=[]
    for trial in sorted((experiment/'runs').iterdir()):
        if not trial.is_dir() or trial.is_symlink() or not (trial/'journal.duckdb').is_file():continue
        try:
            load_checked(trial,source)
            value=json.loads((trial/'worker_validation.json').read_text())
            if value.get('scratch_release',{}).get('complete') is not True:continue
            if not (trial/'artifact_hydrated.json').is_file():continue
        except (OSError,ValueError,KeyError):continue
        candidates.append(trial)
    results=[]
    for trial in candidates:
        require_idle(experiment)
        results.append(evict_trial(experiment,trial,source) if args.apply else
            {'trial':str(trial),'bytes':(trial/'journal.duckdb').stat().st_size,'status':'candidate_archive_not_yet_checked'})
    assert core_fingerprint()==source
    print(json.dumps({'applied':args.apply,'copies':len(results),'logical_bytes':sum(item['bytes'] for item in results),
                      'results':results}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--apply',action='store_true');run(parser.parse_args())
