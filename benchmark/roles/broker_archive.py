"""Pack superseded private snapshots after timing. Leave the measured tree intact."""
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from zipfile import ZIP_DEFLATED, ZipFile

from artifact_io import export_evidence, sha256 as file_digest


def compact_copy(source, destination):
    source = source.resolve()
    pointer = json.loads((source / "ui/dashboard_current.json").read_bytes())
    parent = source / "ui/dashboard_snapshots"
    active = source / "ui" / pointer["path"]
    if active.resolve().parent != parent or not active.is_dir() or active.is_symlink():
        raise ValueError("Missing or unsafe private publication")
    destination.mkdir()
    archive = destination / "previous_publications.zip"
    hashes = {}
    with ZipFile(archive, "x", compression=ZIP_DEFLATED, compresslevel=1) as packed:
        for path in sorted(source.rglob("*")):
            if path.is_symlink() or not path.resolve().is_relative_to(source):
                raise ValueError("Unexpected link in trial")
            if not path.is_file():
                continue
            relative = path.relative_to(source)
            if parent in path.parents and active not in path.parents:
                hashes[relative.as_posix()] = file_digest(path)
                packed.write(path, relative.as_posix())
            else:
                target = destination / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                os.link(path, target)
    with ZipFile(archive) as packed:
        if sorted(packed.namelist()) != sorted(hashes):
            raise ValueError("Incomplete publication archive")
        for name, expected in hashes.items():
            checksum = sha256()
            with packed.open(name) as file:
                while chunk := file.read(1024*1024):
                    checksum.update(chunk)
            if checksum.hexdigest() != expected:
                raise ValueError("Publication archive differs from measured snapshot")
    index = dict(sha256=file_digest(archive), files=hashes, current=pointer["path"])
    (destination / "previous_publications.json").write_text(json.dumps(index, indent=2), encoding="utf8")


def export_live(work, target):
    # The standard release gate needs the native archive beside the original tree.
    output = work.with_suffix(".evidence.zip")
    if output.exists():
        raise FileExistsError(output)
    with tempfile.TemporaryDirectory(dir=work.parent) as directory:
        copy = Path(directory) / work.name
        compact_copy(work, copy)
        report = export_evidence(copy, target)
        os.link(copy.with_suffix(".evidence.zip"), output)
        return report
