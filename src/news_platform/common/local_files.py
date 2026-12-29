"""Prefer local ORC snapshots while retaining read access to legacy archives."""

from pathlib import Path
from tempfile import NamedTemporaryFile

from .local_orc import read_table, write_frame


def _migrated_captures(directory):
    """Resolve logical subfolders kept in the English crawl run summaries."""
    from .bronze_layout import entries

    directory = directory.absolute()
    for root in directory.parents:
        if root.name == "bronze" and directory.is_relative_to(root / "english"):
            for logical, physical, _ in entries(root, "english"):
                if logical.is_relative_to(directory):
                    yield logical, physical
            break


def input_path_for(path):
    """Resolve a snapshot by stem, preferring the migrated copy if both exist."""
    path = Path(path)
    current = path.with_suffix(".orc")
    if current.is_file():
        return current
    for logical, physical in _migrated_captures(current.parent):
        if logical == current.absolute():
            return physical
    archived = path.with_suffix(".parquet")
    return archived if archived.is_file() else current


def table_paths(directory, pattern):
    """Discover one table per stem in a directory containing either format."""
    files = {}
    for suffix in (".parquet", ".orc"):
        for path in directory.glob(pattern + suffix):
            if path.is_file():
                files[path.with_suffix("")] = path
    for logical, physical in _migrated_captures(directory):
        relative = logical.relative_to(directory.absolute())
        if len(relative.parts) == len(Path(pattern).parts) and relative.match(pattern + ".orc"):
            files[(directory / relative).with_suffix("")] = physical
    return files.values()


def register_snapshot(files, source, path, digest, *, original_stem=None):
    """Count a local ORC and its archived Parquet copy as a single crawl."""
    identity = (source, original_stem or path.stem)
    if identity in files:
        previous, checksum = files[identity]
        if checksum != digest and (
            previous.suffix == path.suffix or not read_table(previous).equals(read_table(path))
        ):
            raise ValueError(f"Conflicting Bronze snapshots for {source}: {path.name}")
        if previous.suffix == ".orc":
            return
    files[identity] = (path, digest)


def write_orc_atomic(frame, path):
    """Replace a local snapshot only after a successful ORC write."""
    path = Path(path)
    if path.suffix != ".orc":
        raise ValueError(f"Expected an ORC output path: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as file:
        temporary = Path(file.name)
    try:
        write_frame(frame, temporary)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def write_snapshot(frame, path, data_root):
    """Keep external dashboard archives compatible without writing Parquet in data/."""
    path = Path(path)
    if path.resolve().is_relative_to(Path(data_root).resolve()):
        target = path.with_suffix(".orc")
        write_orc_atomic(frame, target)
    else:
        target = path.with_suffix(".parquet")
        frame.write_parquet(target)
    return target
