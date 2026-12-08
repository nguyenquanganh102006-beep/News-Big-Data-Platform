"""Idle-only physical deduplication of identical PRIVATE publication Gold.

Both original paths remain readable and every logical byte is preserved. No
cross-trial links, original data, primary dashboard or archives are modified.
"""
import argparse
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]

from a2.config import atomic_json
from artifact_io import native_path
from checked_trial import load_checked
from compact_gold_copies import allocated_bytes,logical_path
from evict_journal_copies import require_idle
from experiment import current,core_fingerprint,digest


def link_copy(trial,source,duplicate):
    trial=logical_path(trial);source=logical_path(source);duplicate=logical_path(duplicate)
    assert source.parent==trial and source.name in ('canonical.duckdb','provisional.duckdb')
    parts=duplicate.relative_to(trial).parts
    assert len(parts)==6 and parts[:2]==('ui','dashboard_snapshots') and parts[3]=='gold'
    assert (parts[4],parts[5]) in (('batch','canonical.duckdb'),('streaming','provisional.duckdb'))
    assert source.name==duplicate.name
    src=native_path(source);dst=native_path(duplicate)
    assert src.is_file() and dst.is_file() and not src.is_symlink() and not dst.is_symlink()
    if os.path.samefile(src,dst):return {'status':'already_shared','file':str(duplicate)}
    if dst.stat().st_nlink!=1:return {'status':'other_existing_links_skipped','file':str(duplicate)}
    if src.stat().st_size!=dst.stat().st_size:return {'status':'different_bytes_skipped','file':str(duplicate)}
    checksum=digest(src)
    if digest(dst)!=checksum:return {'status':'different_bytes_skipped','file':str(duplicate)}
    assert src.stat().st_dev==dst.stat().st_dev,'Hard links must stay on one volume'
    token=uuid4().hex
    backup=native_path(duplicate.with_name(duplicate.name+'.before-link-'+token))
    assert not backup.exists()
    record=trial/('publication_copy_link_'+token+'.json')
    report={'status':'prepared','source':source.relative_to(trial).as_posix(),'duplicate':duplicate.relative_to(trial).as_posix(),
        'sha256':checksum,'logical_bytes':src.stat().st_size,'duplicate_allocated_before':allocated_bytes(duplicate),
        'scope':'Same-trial identical immutable Gold shares storage; both paths and bytes retained; filesystem timestamps/link counts may change'}
    atomic_json(native_path(record),report)
    dst.rename(backup);linked=False
    try:
        os.link(src,dst);linked=True
        assert os.path.samefile(src,dst) and digest(dst)==checksum,'Linked copy does not preserve bytes'
        backup.unlink()
        report['status']='shared_bytes_unchanged'
    except BaseException as error:
        if linked:dst.unlink()
        backup.rename(dst)
        report.update(status='failed_original_restored',error=repr(error))
        assert digest(dst)==checksum,'Original backup needs manual audit'
        raise
    finally:
        report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(native_path(record),report)
    return report


def run(args):
    experiment=current(args.experiment).resolve();require_idle(experiment)
    source=json.loads((experiment/'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint()==source
    results=[]
    for trial in sorted((experiment/'runs').iterdir()):
        if not trial.is_dir() or trial.is_symlink():continue
        try:
            load_checked(trial,source)
            proof=json.loads((trial/'worker_validation.json').read_text())
            if proof.get('scratch_release',{}).get('complete') is not True:continue
        except (OSError,ValueError,KeyError):continue
        snapshots=native_path(trial)/'ui/dashboard_snapshots'
        for mode,name in (('batch','canonical.duckdb'),('streaming','provisional.duckdb')):
            for duplicate in sorted(snapshots.glob('*/gold/'+mode+'/'+name)):
                require_idle(experiment)
                results.append(link_copy(trial,trial/name,duplicate) if args.apply else
                    {'status':'candidate_only','source':str(trial/name),'duplicate':str(duplicate)})
    assert core_fingerprint()==source
    print(json.dumps({'applied':args.apply,'results':results}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--apply',action='store_true');run(parser.parse_args())
