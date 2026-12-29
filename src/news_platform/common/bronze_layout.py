"""Local raw captures. Keep their original identity across inventory replays."""

import hashlib
import json
import os
import re
from functools import lru_cache
from datetime import datetime, timezone, timedelta
from pathlib import Path
from threading import Lock
from tempfile import NamedTemporaryFile

from pyarrow import orc, BufferReader

from news_platform.matching.locking import writer_lock

_LOCK = Lock()
_SHARD = re.compile(r"[0-9a-f]{64}\.orc")


def index_path(root):
    return (
        root.parent.parent / "data_artifacts" / "bronze_layout.jsonl"
        if root.parent.name == "data"
        else root.parent / "bronze_layout.jsonl"
    )


def _relative(root, path):
    return (Path("data/bronze") / path.relative_to(root)).as_posix()


def _absolute(root, name):
    rel = Path(name).relative_to("data/bronze")
    if ".." in rel.parts or rel.is_absolute():
        raise ValueError(name)
    return root / rel


@lru_cache(maxsize=1)
def _load(root, index, size, modified):
    rows = []
    groups = {}
    with index.open("rb") as f:
        while f.tell() < size:
            line = f.readline()
            if not line:
                raise ValueError(f"Truncated Bronze index: {index}")
            record = json.loads(line)
            rows.append(
                (
                    _absolute(root, record["original_path"]),
                    _absolute(root, record["path"]),
                    record["sha256"],
                )
            )
            group = Path(record["original_path"]).parts[2]
            groups.setdefault(group, []).append(rows[-1])
    return tuple(rows), groups


def entries(root, group=None):
    root = Path(root).absolute()
    index = index_path(root)
    if not index.is_file():
        return ()
    stat = index.stat()
    rows, groups = _load(root, index, stat.st_size, stat.st_mtime_ns)
    return rows if group is None else groups.get(group, ())


def metadata_path(path):
    path = Path(path)
    root = next((p for p in path.parents if p.name == "bronze"), None)
    if root is None or root.parent.name != "data":
        return path
    return index_path(root).parent / "bronze_metadata" / path.relative_to(root)


def original_path(path):
    path = Path(path)
    if not _SHARD.fullmatch(path.name) or path.parent.parent.name != "bronze":
        return path
    manifest = path.with_suffix(".manifest.json")
    if not manifest.is_file():
        return path
    return _absolute(path.parent.parent, json.loads(manifest.read_text("utf8"))["original_path"])


def source_files(root, source):
    root = Path(root).absolute()
    folder = root / source
    if root not in folder.parents or ".." in Path(source).parts:
        raise ValueError(source)
    files = {
        p.with_suffix(""): p for suffix in ("*.parquet", "*.orc") for p in folder.rglob(suffix)
    }
    for logical, physical, _ in entries(root, Path(source).parts[0]):
        if folder in logical.parents:
            files[logical.with_suffix("")] = physical
    return [files[k] for k in sorted(files)]


def _day(reader):
    for key in ("collected_at", "crawled_at", "system_created_at", "published_at", "pub_date"):
        if key not in reader.schema.names or not reader.nrows:
            continue
        value = reader.read(columns=[key])[key][0].as_py()
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if not dt.tzinfo:
                dt = dt.replace(
                    tzinfo=timezone(timedelta(hours=7))
                    if key == "system_created_at"
                    else timezone.utc
                )
            return dt.astimezone(timezone.utc).date().isoformat()
        except (ValueError, OverflowError):
            pass
    return "unknown-date"


def describe(root, path, expected=None):
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if expected and digest != expected:
        raise ValueError(f"Checksum mismatch: {path}")
    reader = orc.ORCFile(BufferReader(data))
    original = _relative(root, path)
    key = hashlib.sha256((original + "\n" + digest).encode()).hexdigest()
    dest = root / _day(reader) / (key + ".orc")
    return dict(
        original_path=original,
        path=_relative(root, dest),
        sha256=digest,
        rows=reader.nrows,
        format="orc+" + reader.compression.lower(),
        layer="bronze",
        partition_basis="capture_utc",
    )


def install(root, record):
    path = _absolute(root, record["original_path"])
    dest = _absolute(root, record["path"])
    dest.parent.mkdir(exist_ok=True)
    manifest = dest.with_suffix(".manifest.json")
    if dest.exists():
        if hashlib.sha256(dest.read_bytes()).hexdigest() != record["sha256"]:
            raise ValueError(f"Existing file mismatch: {dest}")
        if path.exists() and path != dest:
            if hashlib.sha256(path.read_bytes()).hexdigest() != record["sha256"]:
                raise ValueError(f"Source changed: {path}")
            path.unlink()
    else:
        path.rename(dest)
    if not manifest.exists():
        with NamedTemporaryFile(mode="w", encoding="utf8", dir=dest.parent, delete=False) as f:
            json.dump(record, f)
        os.replace(f.name, manifest)
    elif json.loads(manifest.read_text("utf8")) != record:
        raise ValueError(f"Manifest conflict: {dest}")
    return dest


def publish(path):
    path = Path(path)
    root = next((p for p in path.parents if p.name == "bronze"), None)
    if (
        root is None
        or path.suffix != ".orc"
        or _SHARD.fullmatch(path.name)
        and path.parent.parent == root
    ):
        return path
    record = describe(root, path)
    index = index_path(root)
    with _LOCK, writer_lock(index):
        dest = _absolute(root, record["path"])
        if not dest.exists():
            with index.open("a", encoding="utf8") as f:
                print(json.dumps(record), file=f, flush=True)
                os.fsync(f.fileno())
        return install(root, record)
