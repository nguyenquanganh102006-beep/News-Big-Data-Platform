"""Read-only accounting of restorable DuckDB copies inside private trial exports."""
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path, PurePosixPath
import re
import shutil
import sys
import zipfile

from artifact_io import native_path
from checked_trial import load_checked
from compact_gold_copies import allocated_bytes
from experiment import current, core_fingerprint, digest


def eligible(name):
    return name in ("journal.duckdb","canonical.duckdb","provisional.duckdb") or bool(re.fullmatch(
        r"ui/dashboard_snapshots/[a-zA-Z0-9_-]+/gold/(batch/canonical|streaming/provisional)\.duckdb",name))


def physical(path):
    if sys.platform=="win32":
        return allocated_bytes(path)
    return path.stat().st_blocks*512


def inspect_trial(exp, trial, core):
    if trial.is_symlink() or trial.resolve().parent!=exp/"runs" or not re.fullmatch("[A-Za-z0-9_-]+",trial.name):
        raise ValueError("Not a private trial")
    result = load_checked(trial,core)
    if result["trial_id"]!=trial.name:
        raise ValueError("Trial identity changed")
    metadata = json.loads((trial/"artifact_archive.json").read_bytes())
    hydrated = json.loads((trial/"artifact_hydrated.json").read_bytes())
    proof = json.loads((trial/"worker_validation.json").read_bytes())["scratch_release"]
    archive = exp/"exports"/(trial.name+".evidence.zip")
    checksum = metadata["sha256"]
    if (archive.is_symlink() or archive.resolve().parent!=exp/"exports" or not proof["complete"]
            or metadata["archive_relative_to_experiment"]!=archive.relative_to(exp).as_posix()
            or hydrated["sha256"]!=checksum or proof["archive_sha256"]!=checksum or digest(archive)!=checksum):
        raise ValueError("Archive identity mismatch")
    copies = []
    with zipfile.ZipFile(archive) as bundle:
        names = bundle.namelist()
        if len(names)!=metadata["files"] or len(set(names))!=len(names):
            raise ValueError("Incomplete or ambiguous archive")
        for info in bundle.infolist():
            if not eligible(info.filename):
                continue
            path = trial.joinpath(*PurePosixPath(info.filename).parts)
            io = native_path(path)
            if (path.resolve()!=path or not io.is_file() or io.stat().st_nlink!=1
                    or io.stat().st_size!=info.file_size):
                raise ValueError("Missing or shared copy: "+info.filename)
            h = sha256()
            with bundle.open(info) as source:
                for chunk in iter(lambda:source.read(1024**2),b""):
                    h.update(chunk)
            if h.hexdigest()!=digest(io):
                raise ValueError("Local copy differs: "+info.filename)
            copies.append(dict(file=info.filename,sha256=h.hexdigest(),allocated=physical(path)))
    return dict(trial=trial.name,archive_sha256=checksum,copies=copies)


def inventory(exp):
    core = core_fingerprint()
    if json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]!=core:
        raise ValueError("Changed business core")
    trials,excluded,totals = [],{},Counter()
    for trial in sorted((exp/"runs").iterdir()):
        if not all((trial/f).is_file() for f in ("worker_validation.json","artifact_hydrated.json","artifact_archive.json")):
            continue
        try:
            checked = inspect_trial(exp,trial,core)
        except (KeyError,ValueError,OSError,zipfile.BadZipFile) as error:
            excluded[trial.name] = str(error)
            continue
        for item in checked["copies"]:
            totals[Path(item["file"]).name]+=item["allocated"]
        trials.append(checked)
    return dict(status="passed",scope="Inventory only. No files modified or removed.",
                core_sha256=core,trials=trials,excluded=excluded,verified_bytes=dict(totals),
                host_free_bytes=shutil.disk_usage(exp).free)


if __name__=="__main__":
    exp = current(sys.argv[1]).resolve()
    report = inventory(exp)
    with (exp/"verified_cache_inventory_v1.json").open("x",encoding="utf8") as out:
        json.dump(report,out,indent=2)
