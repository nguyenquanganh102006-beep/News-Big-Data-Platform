"""Offline, restartable local data/ migration. Original bytes stay outside data/."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import shutil
import os
from collections import defaultdict
from pathlib import Path
from functools import lru_cache
from threading import Lock
from time import monotonic, sleep

import pyarrow as pa
from pyarrow import orc, parquet

from news_platform.common.local_orc import _encode, read_table, write_table, _timezone_db
from news_platform.matching.locking import writer_lock

ROOT = Path("data")
LOG = Path("data_artifacts/orc_migration")
lock = Lock()


def hash_file(path):
    h = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def verify(path, source):
    file = orc.ORCFile(str(path))
    if file.compression != "SNAPPY" or file.nrows != source.metadata.num_rows:
        raise ValueError("Incorrect ORC compression or row count")
    from news_platform.common.local_orc import _decode

    offset = 0
    parts = iter(source.iter_batches(batch_size=4096, use_threads=False))
    part = next(parts, None)
    for stripe in range(file.nstripes):
        actual = _decode(pa.Table.from_batches([file.read_stripe(stripe)]))
        start = 0
        while start < len(actual):
            if part is None:
                raise ValueError("Extra rows")
            n = min(len(part) - offset, len(actual) - start)
            expected = pa.Table.from_batches([part.slice(offset, n)])
            if not expected.equals(actual.slice(start, n)):
                raise ValueError(
                    "Changed values in "
                    + str(
                        [
                            f.name
                            for i, f in enumerate(expected.schema)
                            if not expected.column(i).equals(actual.column(i).slice(start, n))
                        ]
                    )
                )
            start += n
            offset += n
            if offset == len(part):
                part = next(parts, None)
                offset = 0
    if part is not None and len(part):
        raise ValueError("Missing ORC rows")


@lru_cache(maxsize=4096)
def safe_directory(parent, backup_dir):
    if not parent.resolve(strict=True).is_relative_to(ROOT.resolve(strict=True)):
        raise ValueError("Outside data directory")
    backup_dir.mkdir(parents=True, exist_ok=True)
    if not backup_dir.resolve(strict=True).is_relative_to(LOG.resolve(strict=True)):
        raise ValueError("Outside backup directory")


def migrate(source, log):
    target = source.with_suffix(".orc")
    backup = LOG / "originals" / source.relative_to(ROOT)
    tmp = target.with_suffix(".orc.migrating")
    safe_directory(source.parent, backup.parent)
    if source.is_symlink():
        raise ValueError("Outside migration root")
    if backup.exists() or target.is_symlink() or tmp.is_symlink():
        raise FileExistsError(backup)
    before = source.stat()
    big = before.st_size > 2 * 1024 * 1024
    raw = None if big else source.read_bytes()
    original = hash_file(source) if big else sha256(raw).hexdigest()
    with parquet.ParquetFile(str(source) if big else pa.BufferReader(raw)) as pq:
        original_table = None if big else pq.read(use_threads=False)
        dest = target if target.exists() else tmp
        if dest == tmp:
            if big:
                with orc.ORCWriter(str(tmp), compression="snappy", stripe_size=8388608) as writer:
                    for batch in pq.iter_batches(batch_size=4096, use_threads=False):
                        writer.write(_encode(pa.Table.from_batches([batch])))
            else:
                sink = pa.BufferOutputStream()
                write_table(original_table, sink)
                tmp.write_bytes(sink.getvalue())
        if big:
            verify(dest, pq)
        else:
            data = dest.read_bytes()
            actual = read_table(data)
            if orc.ORCFile(
                pa.BufferReader(data)
            ).compression != "SNAPPY" or not original_table.equals(actual):
                raise ValueError("ORC round-trip mismatch")
        digest = hash_file(dest) if big else sha256(data).hexdigest()
        rows = pq.metadata.num_rows
    if source.stat().st_mtime_ns != before.st_mtime_ns:
        raise RuntimeError("Input changed during verification")
    if dest == tmp:
        tmp.rename(target)
    record = dict(
        source=source.as_posix(),
        target=target.as_posix(),
        backup=backup.as_posix(),
        rows=rows,
        source_sha256=original,
        target_sha256=digest,
    )
    with lock:
        log.write(json.dumps(record, ensure_ascii=False) + "\n")
        log.flush()
    source.rename(backup)
    return rows


def move_directory(source, destination):
    for retry in range(10):
        try:
            source.rename(destination)
            return
        except PermissionError:
            if retry == 9:
                raise
            sleep(0.2 * (retry + 1))


def migrate_leaf(parent, files, out, pool):
    """Publish a verified directory in two renames when all its data files are new."""
    rel = parent.relative_to(ROOT)
    archive = LOG / "originals" / rel
    staged = LOG / "staging" / rel
    if archive.exists() or staged.is_symlink() or parent.is_symlink() or len(rel.parts) < 2:
        return None

    def snapshot():
        with os.scandir(parent) as items:
            return {
                item.name: (item.stat().st_size, item.stat().st_mtime_ns)
                for item in items
                if item.is_file(follow_symlinks=False)
            }

    names = snapshot()
    if (
        set(names) != {f.name for f in files} | ({"export_checkpoint.json"} & names.keys())
        or set(names) != {f.name for f in parent.iterdir()}
        or max(v[0] for v in names.values()) > 2097152
    ):
        return None
    archive.parent.mkdir(parents=True, exist_ok=True)
    staged.mkdir(parents=True, exist_ok=True)
    if not {p.name for p in staged.iterdir()} <= {p.with_suffix(".orc").name for p in files} | {
        "export_checkpoint.json"
    }:
        raise ValueError(f"Unknown files in {staged}")
    if (
        not parent.resolve(strict=True).is_relative_to(ROOT.resolve(strict=True))
        or not archive.parent.resolve(strict=True).is_relative_to(LOG.resolve(strict=True))
        or not staged.resolve(strict=True).is_relative_to(LOG.resolve(strict=True))
    ):
        raise RuntimeError("Unsafe migration directory")

    def convert(source):
        target = source.with_suffix(".orc")
        raw = source.read_bytes()
        table = parquet.ParquetFile(pa.BufferReader(raw)).read(use_threads=False)
        sink = pa.BufferOutputStream()
        write_table(table, sink)
        dest = staged / target.name
        if dest.exists():
            payload = dest.read_bytes()
        else:
            with dest.open("x+b") as stream:
                stream.write(sink.getvalue())
                stream.seek(0)
                payload = stream.read()
        result = orc.ORCFile(pa.BufferReader(payload))
        if result.compression != "SNAPPY" or not table.equals(read_table(payload)):
            raise ValueError(f"ORC round-trip mismatch {source}")
        return dict(
            source=source.as_posix(),
            target=target.as_posix(),
            backup=(archive / source.name).as_posix(),
            rows=table.num_rows,
            source_sha256=sha256(raw).hexdigest(),
            target_sha256=sha256(payload).hexdigest(),
        )

    records = list(pool.map(convert, files))
    if "export_checkpoint.json" in names:
        shutil.copy2(parent / "export_checkpoint.json", staged / "export_checkpoint.json")
    if snapshot() != names or set(names) != {f.name for f in parent.iterdir()}:
        raise RuntimeError("Source directory changed")
    move_directory(parent, archive)
    try:
        move_directory(staged, parent)
    except BaseException:
        move_directory(archive, parent)
        raise
    out.writelines(json.dumps(record, ensure_ascii=False) + "\n" for record in records)
    out.flush()
    return sum(record["rows"] for record in records)


def finalize_manifest():
    """A restart after log flush but before archival can repeat a receipt."""
    manifest = LOG / "manifest.jsonl"
    records = {}
    repeated = False
    with manifest.open(encoding="utf8") as stream:
        for line in stream:
            item = json.loads(line)
            key = item["source"]
            if key in records:
                if json.loads(records[key]) != item:
                    raise ValueError(f"Conflicting migration receipts for {key}")
                repeated = True
            records[key] = line
    if repeated:
        tmp = manifest.with_suffix(".tmp")
        with tmp.open("w", encoding="utf8") as stream:
            stream.writelines(records.values())
        tmp.replace(manifest)


def update_pointers():
    """Update live file references only. Audit manifests keep the original provenance."""
    for pointer in ROOT.rglob("*_current.json"):
        original = pointer.read_bytes()
        data = json.loads(original)

        def resolve(value):
            if isinstance(value, dict):
                return {k: resolve(v) for k, v in value.items()}
            if isinstance(value, list):
                return [resolve(v) for v in value]
            if isinstance(value, str) and value.endswith(".parquet"):
                old = Path(value)
                new = old.with_suffix(".orc")
                if (
                    new.resolve().is_relative_to(ROOT.resolve())
                    and new.is_file()
                    and not old.exists()
                ):
                    return str(new)
            return value

        updated = resolve(data)
        if updated != data:
            backup = LOG / "pointers" / pointer.relative_to(ROOT)
            backup.parent.mkdir(parents=True, exist_ok=True)
            if not backup.exists():
                backup.write_bytes(original)
            tmp = pointer.with_suffix(".json.migrating")
            tmp.write_text(json.dumps(updated, ensure_ascii=False, indent=2), encoding="utf8")
            tmp.replace(pointer)


def main():
    _timezone_db()
    start = monotonic()
    LOG.mkdir(exist_ok=True, parents=True)
    paths = list(ROOT.rglob("*.parquet"))
    done = rows = errors = 0
    print("inputs", len(paths), flush=True)
    with (LOG / "manifest.jsonl").open("a", encoding="utf8") as out, ThreadPoolExecutor(6) as pool:

        def run(path):
            try:
                return migrate(path, out)
            except Exception as exc:
                print("ERROR", path, repr(exc)[:250], flush=True)
                return None

        for layer in ("gold", "bronze", "silver"):
            files = [p for p in paths if p.parts[1] == layer]
            if layer == "bronze":
                by_parent = defaultdict(list)
                for f in files:
                    by_parent[f.parent].append(f)
                files = []
                for parent, leaf in by_parent.items():
                    try:
                        count = migrate_leaf(parent, leaf, out, pool)
                    except PermissionError:
                        if not parent.is_dir() or not all(p.is_file() for p in leaf):
                            raise
                        count = None
                    if count is None:
                        files.extend(leaf)
                    else:
                        done += len(leaf)
                        rows += count
                        print(layer, done, rows, errors, round(monotonic() - start, 1), flush=True)
            for i in range(0, len(files), 500):
                group = files[i : i + 500]
                small = [p for p in group if p.stat().st_size <= 2 * 1024 * 1024]
                large = set(group) - set(small)
                # Wide Silver schemas cause heavy Arrow allocator contention on Windows.
                counts = list(map(run, small) if layer == "silver" else pool.map(run, small))
                counts.extend(map(run, large))
                done += len(counts)
                rows += sum(x or 0 for x in counts)
                errors += counts.count(None)
                print(layer, done, rows, errors, round(monotonic() - start, 1), flush=True)
                if errors > 20:
                    raise RuntimeError("Too many errors")
    if errors or done != len(paths):
        raise RuntimeError("Review remaining inputs")
    finalize_manifest()
    update_pointers()


if __name__ == "__main__":
    with writer_lock(LOG / "migration"):
        main()
