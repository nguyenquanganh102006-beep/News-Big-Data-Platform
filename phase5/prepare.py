"""Immutable real Bronze fixtures. The broker-side reader needs only stdlib."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from itertools import islice
import json
from math import ceil
import os
from pathlib import Path
import sqlite3
import struct
import sys
from tempfile import TemporaryDirectory
import zlib

from .plans import SIZES

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
BRONZE = ROOT / "data/bronze"
OUTPUT = ROOT / "data_artifacts/phase5"
INVENTORY = ROOT / "docs/benchmark/phase_0_1/crawl_files.csv"
HEADER = struct.Struct(">QI64s")
LIMIT = 8388608
VN = timezone(timedelta(hours=7))
UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SEED = 31


def _root(root):
    if root is not None:
        return Path(root)
    return Path(os.environ.get("PHASE5_FIXTURES", "/fixtures" if Path("/fixtures").is_dir() else OUTPUT))


def manifest(size, root=None):
    if size not in SIZES:
        raise ValueError("Unknown Phase 5 size")
    meta = json.loads((_root(root) / f"{size}.json").read_bytes())
    if meta["size"] != size or meta["count"] != SIZES[size] or meta["format"] != 1:
        raise ValueError("Fixture metadata mismatch")
    lock = HERE / "fixtures" / f"{size}.json"
    if lock.exists() and json.loads(lock.read_bytes()) != meta:
        raise ValueError("Fixture differs from the recorded manifest")
    return meta


def records(size, root=None):
    """Yield logical key, exact value bytes, capture offset (s). Verify the file at EOF."""
    meta = manifest(size, root)
    check = sha256()
    last = 0
    with (_root(root) / f"{size}.bin").open("rb") as stream:
        for i in range(meta["count"]):
            header = stream.read(HEADER.size)
            if len(header) != HEADER.size:
                raise ValueError("Truncated fixture header")
            offset, length, key = HEADER.unpack(header)
            if not 0 < length <= LIMIT or offset < last or (i == 0 and offset != 0):
                raise ValueError("Invalid fixture frame")
            last = offset
            value = stream.read(length)
            checksum = stream.read(32)
            if len(value) != length or sha256(header + value).digest() != checksum:
                raise ValueError("Corrupt message, key or arrival time")
            check.update(header)
            check.update(value)
            check.update(checksum)
            yield key, value, offset / 1_000_000
        if stream.read(1) or check.hexdigest() != meta["sha256"]:
            raise ValueError("Fixture checksum mismatch")


def verify(size, root=None):
    for _ in records(size, root):
        pass
    return manifest(size, root)


def _capture(row):
    raw = row.get("crawled_at") or row.get("collected_at") or row.get("system_created_at")
    if not raw:
        raise ValueError("Missing real capture time")
    dt = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=VN)
    return dt.astimezone(UTC)


def _file(path):
    import polars as pl
    from preprocessors.utils import dedup_make_article_key, dedup_normalize_article_url
    rel = path.relative_to(BRONZE)
    if ".." in rel.parts:
        raise ValueError("Invalid Bronze path")
    data = path.read_bytes()
    digest = sha256(data).hexdigest()
    for index, row in enumerate(pl.read_parquet(data).iter_rows(named=True)):
        # Follow src/a2/producer.py's envelope mapping, without cleaning the article.
        if len(rel.parts) == 2:
            row["source"] = path.parent.name
        else:
            source = path.stem if rel.parts[0] == "english" else path.parent.name
            row["source"] = row.get("source") or row.get("source_domain") or source
            row["link"] = row.get("link") or row.get("url")
            row["pub_date"] = row.get("pub_date") or row.get("published_at")
            row["description"] = row.get("description") or ""
        key = dedup_make_article_key(row["source"], dedup_normalize_article_url(row.get("link")))
        if not key:
            raise ValueError(f"Invalid article key at {rel}:{index}")
        dt = _capture(row)
        ref = f"{rel.as_posix()}:{index}"
        obj = dict(schema_version=1, article=row, bronze_reference=ref,
                   bronze_sha256=digest, sent_at=dt.isoformat())
        value = json.dumps(obj, ensure_ascii=False, default=str, allow_nan=False).encode("utf8")
        yield (dt-EPOCH)//timedelta(microseconds=1), ref, key.encode("ascii"), value


def _inputs(size, n):
    hour = "2026-11-28 10" if size == "pilot" else "2026-12-01 16"
    with INVENTORY.open(encoding="utf-8-sig", newline="") as stream:
        items = sorted((r for r in csv.DictReader(stream) if r["first_capture"].startswith(hour)),
                       key=lambda r: (r["first_capture"], r["file"]))
    count = 0
    for entry in items:
        yield ROOT / entry["file"]
        count += int(entry["n"])
        if size == "smoke" and count >= 650:
            return
        if size == "pilot" and count >= 1200:
            return
    if n > count:
        # Sample whole files in a fixed order instead of selecting the first
        # publisher alphabetically. Sort the selected articles by capture below.
        files = BRONZE.glob("history_2026/*/backfill500k_*.parquet")
        def rank(p):
            return sha256(f"{SEED}:{p.relative_to(BRONZE).as_posix()}".encode()).digest()
        yield from sorted(files, key=rank)


def _selected(size, folder):
    n = SIZES[size]
    # Disk-backed sort keeps article bodies out of the in-memory sort keys.
    db = sqlite3.connect(folder / "trace.sqlite")
    try:
        db.execute("PRAGMA temp_store=FILE")
        db.execute("CREATE TABLE trace(t INTEGER, ref TEXT PRIMARY KEY, k BLOB, v BLOB)")
        for path in _inputs(size, n):
            db.executemany("INSERT INTO trace VALUES(?,?,?,?)", _file(path))
            if size not in ("smoke", "pilot") and db.total_changes >= n:
                break
        source = db.execute("SELECT t,ref,k,v FROM trace ORDER BY t,ref")
        # Smoke spans part of the joint Vietnamese/English turn, with no
        # manufactured arrivals. The larger fixtures preserve contiguous rows.
        if size == "smoke":
            source = islice(source, 0, None, max(1, db.total_changes // n))
        yield from islice(source, n)
    finally:
        db.close()


def _write(path, size, rows):
    files, keys, sources, sizes, windows = {}, Counter(), Counter(), [], Counter()
    check, compressor, compressed = sha256(), zlib.compressobj(level=1), 0
    prior, changes, unchanged = {}, 0, 0
    first = last = None
    histogram = Counter()
    with path.open("xb") as dest:
        for stamp, ref, key, value in rows:
            if len(key) != 64 or len(value) > LIMIT or not value or (last is not None and stamp < last):
                raise ValueError("Bad Phase 5 input")
            first = stamp if first is None else first
            last = stamp
            relative = stamp - first
            header = HEADER.pack(relative, len(value), key)
            packet = header + value + sha256(header+value).digest()
            check.update(packet)
            dest.write(packet)
            msg = json.loads(value)
            files[ref.rsplit(":", 1)[0]] = msg["bronze_sha256"]
            article = msg["article"]
            sources[article["source"]] += 1
            signature = sha256(json.dumps([article.get(c) or "" for c in
                               ("source", "title", "description", "content", "link", "pub_date")],
                               ensure_ascii=False).encode()).digest()
            if key in prior:
                if prior[key] == signature:
                    unchanged += 1
                else:
                    changes += 1
            prior[key] = signature
            keys[key] += 1
            windows[relative//5_000_000] += 1
            sizes.append(len(value))
            histogram[next(x for x in (1024,4096,16384,65536,262144,1048576,LIMIT) if len(value)<=x)] += 1
            compressed += len(compressor.compress(value))
    n = len(sizes)
    if n != SIZES[size]:
        raise ValueError(f"Only {n} messages for {size}")
    sizes.sort()
    compressed += len(compressor.flush())
    return dict(format=1, size=size, count=n, sha256=check.hexdigest(), seed=SEED,
                total_bytes=sum(sizes), max_bytes=sizes[-1], avg_bytes=sum(sizes)/n,
                percentile_bytes={f"p{q}":sizes[ceil(q*n/100)-1] for q in (50,95,99)},
                histogram_upper_bound_bytes=dict(histogram), source_counts=dict(sources),
                source_files=len(files), source_set_sha256=sha256(json.dumps(files,sort_keys=True).encode()).hexdigest(),
                distinct_keys=len(keys), key_frequency_histogram=dict(Counter(keys.values())),
                repeated_raw_fields=unchanged, changed_raw_fields=changes,
                zlib1_compressed_over_raw=compressed/sum(sizes), span_seconds=(last-first)/1_000_000,
                first_capture_utc=(EPOCH+timedelta(microseconds=first)).isoformat(),
                last_capture_utc=(EPOCH+timedelta(microseconds=last)).isoformat(),
                arrivals_nonempty_5s_buckets=dict(windows))


def prepare(size):
    if size not in SIZES:
        raise ValueError("Unknown fixture")
    if size != "smoke" and os.environ.get("PHASE5_PREPARED_GUARD") != "1":
        raise RuntimeError("Use python -m phase5.launch prepare --size all after Phase 3/4")
    lock = HERE / "fixtures" / f"{size}.json"
    OUTPUT.mkdir(parents=True, exist_ok=True)
    target, meta = OUTPUT / f"{size}.bin", OUTPUT / f"{size}.json"
    if meta.exists():
        stats = verify(size, OUTPUT)
    else:
        with TemporaryDirectory(dir=OUTPUT) as work:
            folder = Path(work)
            part = folder / target.name
            _stats = _write(part, size, _selected(size, folder))
            (folder / meta.name).write_text(json.dumps(_stats, sort_keys=True), encoding="utf8")
            stats = verify(size, folder)
            if target.exists():
                raise FileExistsError("Unpaired fixture file, inspect before retry")
            part.rename(target)
            (folder / meta.name).rename(meta)
    if not lock.exists():
        lock.parent.mkdir(exist_ok=True)
        with lock.open("x", encoding="utf8") as out:
            json.dump(stats, out, indent=2, sort_keys=True)
            out.write("\n")
    return stats


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--size", choices=[*SIZES, "all"], default="smoke")
    size = args.parse_args().size
    os.environ.setdefault("POLARS_MAX_THREADS", "1")
    sys.path.insert(0, str(ROOT / "src"))
    for name in (SIZES if size == "all" else [size]):
        result = prepare(name)
        print(name, result["count"], result["sha256"], flush=True)
