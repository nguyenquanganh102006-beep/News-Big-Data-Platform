"""Fast immutable evidence transfer across Docker Desktop's shared filesystem.

Measured IO stays on the Linux volume. Package after measuring, transfer one
archive and hydrate with host-native IO before any post-validation reads.
"""
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import time
import zipfile
from a2.config import atomic_json


def sha256(path):
    hasher = hashlib.sha256()
    with Path(path).open('rb') as source:
        for chunk in iter(lambda: source.read(1024*1024), b''):
            hasher.update(chunk)
    return hasher.hexdigest()


def export_evidence(source, target):
    source, target = Path(source).resolve(), Path(target).resolve()
    assert source != target and not target.is_relative_to(source)
    target.mkdir(parents=True, exist_ok=True)
    assert not (target/'artifact_archive.json').exists(), 'Do not replace exported evidence'
    started = time.perf_counter()
    archive = source.with_suffix('.evidence.zip')
    assert not archive.exists()
    count = 0
    with zipfile.ZipFile(archive, 'x', compression=zipfile.ZIP_DEFLATED, compresslevel=1,
                         strict_timestamps=False) as zipped:
        for file in sorted(source.rglob('*')):
            if file.is_file():
                assert file.resolve().is_relative_to(source), 'Evidence contains an external symlink'
                zipped.write(file, file.relative_to(source).as_posix())
                count += 1
    destination = target.parents[1]/'exports'/archive.name
    destination.parent.mkdir(exist_ok=True)
    assert not destination.exists()
    shutil.copy2(archive, destination)
    signature = sha256(archive)
    assert sha256(destination) == signature
    # The controller can discover the terminal result without unpacking yet.
    for name in ('result.json', 'config.json', 'fault_validation.json', 'update_validation.json', 'matching_validation.json', 'query_validation.json'):
        if (source/name).exists():
            shutil.copy2(source/name, target/name)
    manifest = {'archive_relative_to_experiment': destination.relative_to(target.parents[1]).as_posix(),
                'sha256': signature, 'files': count, 'bytes': destination.stat().st_size,
                'export_seconds': time.perf_counter()-started,
                'scope': 'After measured processing; includes packaging and host transfer, not host hydration'}
    atomic_json(target/'artifact_archive.json', manifest)
    return manifest


def native_path(path):
    path = Path(path).resolve()
    return Path('\\\\?\\'+str(path)) if os.name == 'nt' else path


def hydrate_evidence(target):
    target = Path(target).resolve()
    marker = target/'artifact_archive.json'
    if not marker.exists():
        return False  # Legacy directory export remains supported.
    manifest = json.loads(marker.read_text(encoding='utf-8'))
    complete = target/'artifact_hydrated.json'
    if complete.exists():
        assert json.loads(complete.read_text())['sha256'] == manifest['sha256']
        return True
    experiment = target.parents[1]
    archive = (experiment/manifest['archive_relative_to_experiment']).resolve()
    assert archive.is_relative_to(experiment) and sha256(archive) == manifest['sha256']
    started = time.perf_counter()
    with zipfile.ZipFile(archive) as zipped:
        members = zipped.infolist()
        assert len(members) == manifest['files']
        for member in members:
            relative = PurePosixPath(member.filename)
            assert not relative.is_absolute() and '..' not in relative.parts
            output = target.joinpath(*relative.parts)
            assert output.resolve().is_relative_to(target)
            if member.is_dir():
                native_path(output).mkdir(parents=True, exist_ok=True)
                continue
            native_path(output.parent).mkdir(parents=True, exist_ok=True)
            with zipped.open(member) as source, native_path(output).open('wb') as destination:
                shutil.copyfileobj(source, destination)
    atomic_json(complete, {'sha256': manifest['sha256'], 'files': manifest['files'],
                           'hydrate_seconds': time.perf_counter()-started})
    return True
