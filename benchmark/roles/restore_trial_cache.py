"""Restore selected benchmark DuckDB cache files without rewriting any existing evidence."""
import argparse
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
from uuid import uuid4
from zipfile import ZipFile

from artifact_io import native_path
from checked_trial import load_checked
from evict_journal_copies import require_idle
from experiment import core_fingerprint, current, digest
from verified_cache_inventory import eligible


def trial_folder(exp, name):
    if not re.fullmatch("[a-zA-Z0-9_-]+",name):
        raise ValueError("Invalid trial ID")
    home = exp/"runs"/name
    if home.is_symlink() or home.resolve()!=home or not home.is_dir():
        raise ValueError("Expected an existing private trial")
    return home


def archive_for(exp, home, source):
    if load_checked(home,source)["trial_id"] != home.name:
        raise ValueError("Trial mismatch")
    archive = exp/"exports"/(home.name+".evidence.zip")
    metadata = json.loads((home/"artifact_archive.json").read_bytes())
    proof = json.loads((home/"worker_validation.json").read_bytes())["scratch_release"]
    if (archive.resolve()!=archive or archive.is_symlink() or proof["complete"] is not True
            or metadata["archive_relative_to_experiment"]!=archive.relative_to(exp).as_posix()
            or metadata["sha256"]!=proof["archive_sha256"] or digest(archive)!=metadata["sha256"]):
        raise ValueError("Archive integrity mismatch")
    return archive, metadata


def extract_member(bundle, name, target, expected=None):
    """Use exclusive creation for both staging and final publication."""
    if not eligible(name):
        raise ValueError("Unexpected member")
    stage = target.with_name(".restore-"+uuid4().hex)
    with stage.open("xb") as out:
        try:
            with bundle.open(name) as stream:
                shutil.copyfileobj(stream,out,1024**2)
            out.flush()
            os.fsync(out.fileno())
        except BaseException:
            out.close()
            stage.unlink()
            raise
    try:
        signature = digest(stage)
        if expected is not None and signature != expected:
            raise ValueError("Incorrect restored content")
        os.link(stage,target)
        return signature
    finally:
        stage.unlink()


def restore_marker(home, metadata, files):
    marker = home/"artifact_hydrated.json"
    if marker.exists():
        return False
    for record in sorted(native_path(home).glob("private_cache_release_*.json"),key=lambda p:p.stat().st_mtime_ns,reverse=True):
        if record.is_symlink():
            raise ValueError("Unsafe release record")
        report = json.loads(record.read_bytes())
        saved = report["marker_backup"]
        if (not re.fullmatch("artifact_hydrated_before_release_[0-9a-f]{32}.json",saved)
                or report["trial"]!=home.name or report["archive_sha256"]!=metadata["sha256"]):
            raise ValueError("Inconsistent release record")
        backup = native_path(home/saved)
        if backup.is_symlink() or json.loads(backup.read_bytes())["sha256"]!=metadata["sha256"]:
            raise ValueError("Marker mismatch")
        for item in report["copies"]:
            if not eligible(item["file"]):
                raise ValueError("Unsafe cache record")
            path = home.joinpath(*PurePosixPath(item["file"]).parts)
            if path.resolve()!=path or digest(native_path(path))!=item["sha256"]:
                raise ValueError("Restored cache differs from release evidence")
        for name in files:
            rel = PurePosixPath(name)
            path = home.joinpath(*rel.parts)
            if (rel.is_absolute() or ".." in rel.parts or not path.resolve().is_relative_to(home)
                    or not native_path(path).exists()):
                raise ValueError("Incomplete trial after selective restoration")
        with marker.open("xb") as output:
            output.write(backup.read_bytes())
        return True
    return False


def restore(exp, name, source, *, destination=None):
    home = trial_folder(exp,name)
    archive, metadata = archive_for(exp,home,source)
    root = home if destination is None else destination.resolve()
    if destination is not None:
        if root.is_relative_to(exp) or root.exists():
            raise ValueError("Rehearsal needs a new directory outside the experiment")
        root.mkdir(parents=True)
    else:
        require_idle(exp)
    restored = {}
    with ZipFile(archive) as bundle:
        files = bundle.namelist()
        if len(files)!=metadata["files"] or len(set(files))!=len(files):
            raise ValueError("Archive member list differs")
        for member in files:
            if not eligible(member):
                continue
            relative = PurePosixPath(member)
            path = root.joinpath(*relative.parts)
            if path.resolve()!=path or path.is_symlink():
                raise ValueError("Unsafe output")
            output = native_path(path)
            if output.exists():
                continue
            if destination is not None:
                output.parent.mkdir(parents=True,exist_ok=True)
                original = home.joinpath(*relative.parts)
                if original.resolve()!=original:
                    raise ValueError("Unexpected trial path")
                expected = digest(native_path(original))
            else:
                expected = None
            restored[member] = extract_member(bundle, member, output, expected)
    marker_restored = destination is None and restore_marker(home,metadata,files)
    return dict(trial=name, restored=restored, archive_sha256=metadata["sha256"],marker_restored=marker_restored,
                rehearsal=destination is not None)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--experiment",required=True)
    parser.add_argument("--trial",required=True)
    options = parser.add_mutually_exclusive_group(required=True)
    options.add_argument("--rehearse",type=Path)
    options.add_argument("--restore-missing",action="store_true")
    args = parser.parse_args()
    exp = current(args.experiment).resolve()
    source = core_fingerprint()
    if json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]!=source:
        raise ValueError("Unexpected business core")
    print(json.dumps(restore(exp,args.trial,source,destination=args.rehearse)))
