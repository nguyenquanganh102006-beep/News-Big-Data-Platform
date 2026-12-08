"""Idle-only NTFS compression of validated private benchmark Gold copies.

Logical file bytes and archives are preserved. Default only lists candidates.
Must not run alongside measured queues or deferred continuations.
"""
import argparse
import ctypes
from datetime import datetime,timezone
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(Path(__file__).parent)]
from a2.config import atomic_json
from artifact_io import native_path
from checked_trial import load_checked
from evict_journal_copies import require_idle
from experiment import current,core_fingerprint,digest


def allocated_bytes(path):
    if sys.platform!='win32':raise OSError('NTFS compression is a Windows-only maintenance operation')
    library=ctypes.WinDLL('kernel32',use_last_error=True)
    function=library.GetCompressedFileSizeW
    function.argtypes=[ctypes.c_wchar_p,ctypes.POINTER(ctypes.c_ulong)]
    function.restype=ctypes.c_ulong
    high=ctypes.c_ulong();ctypes.set_last_error(0)
    low=function(str(native_path(path)),ctypes.byref(high))
    if low==0xffffffff and ctypes.get_last_error():raise ctypes.WinError(ctypes.get_last_error())
    return (high.value<<32)+low


def logical_path(path):
    value=str(path)
    if sys.platform=='win32' and value.startswith('\\\\?\\') and len(value)>5 and value[5]==':':value=value[4:]
    return Path(value).resolve()


def compact_copy(path):
    path=logical_path(path);io=native_path(path)
    assert path.name in ('canonical.duckdb','provisional.duckdb') and io.is_file()
    checksum=digest(io);size=io.stat().st_size
    record=path.parent/('gold_copy_compression_'+uuid4().hex+'.json')
    report={'file':path.name,'status':'prepared','sha256':checksum,'logical_bytes':size,
        'allocated_before':allocated_bytes(path),'scope':'NTFS physical compression only; no database rewrite or archive deletion'}
    atomic_json(native_path(record),report)
    try:
        # compact.exe rejects the extended-length prefix; use a bounded literal
        # basename from the already-validated private trial working directory.
        completed=subprocess.run(['compact.exe','/C','/I','/Q',path.name],cwd=native_path(path.parent) if len(str(path.parent))>240 else path.parent,capture_output=True,text=True,errors='replace')
        report.update(exit_code=completed.returncode,stdout=completed.stdout,stderr=completed.stderr)
        assert io.stat().st_size==size and digest(io)==checksum,'Logical Gold bytes changed; audit the preserved archive'
        assert completed.returncode==0,'NTFS compression failed'
        report.update(status='compressed_bytes_unchanged',allocated_after=allocated_bytes(path))
    except BaseException as error:report.update(status='failed',error=repr(error));raise
    finally:
        report['finished_at']=datetime.now(timezone.utc).isoformat();atomic_json(native_path(record),report)
    return report


def run(args):
    experiment=current(args.experiment).resolve();require_idle(experiment)
    if sys.platform!='win32':raise OSError('Use this maintenance tool only on the Windows host')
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
        base=native_path(trial)
        paths=[base/name for name in ('provisional.duckdb','canonical.duckdb')]
        # These are copies inside PRIVATE trial publications, never the main
        # dashboard. Use native paths when enumerating deeply nested UI facts.
        snapshots=base/'ui/dashboard_snapshots'
        paths+=sorted(snapshots.glob('*/gold/batch/canonical.duckdb'))
        paths+=sorted(snapshots.glob('*/gold/streaming/provisional.duckdb'))
        for io in paths:
            if not io.is_file() or io.is_symlink():continue
            if getattr(io.stat(),'st_file_attributes',0)&0x800:continue
            path=logical_path(io)
            assert path.is_relative_to(trial.resolve())
            require_idle(experiment)
            results.append(compact_copy(path) if args.apply else
                {'file':str(path),'logical_bytes':io.stat().st_size,'allocated_bytes':allocated_bytes(path),'status':'candidate_only'})
    assert core_fingerprint()==source
    print(json.dumps({'applied':args.apply,'files':len(results),'results':results}),flush=True)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--experiment',required=True)
    parser.add_argument('--apply',action='store_true');run(parser.parse_args())
