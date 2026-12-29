"""Freeze newly closed Bronze files into append-only Batch waves."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq

from news_platform.matching.locking import writer_lock
from scripts.backfill.history_inventory import (
    FIELDS,
    atomic,
    bronze_captures,
    current_sources,
    prepare,
    read,
)


SCHEMA = pa.schema([(k, pa.int64() if k == "input_ordinal" else pa.string()) for k in FIELDS])


def _scan(db, captures, wave, report):
    known = current_sources(dict(db.execute("SELECT path,sha FROM files")), captures)
    pending = [c for c in captures if c.original.as_posix() not in known]
    now = datetime.now(timezone.utc)
    report("scanning", remaining_files=len(pending))
    with ThreadPoolExecutor(4) as pool:
        for offset in range(0, len(pending), 64):
            group = pending[offset : offset + 64]
            with db:
                for path, digest, n, table in pool.map(read, group):
                    name = path.as_posix()
                    rejected = Counter()
                    rows = []
                    for ordinal, record in enumerate(table.to_pylist()):
                        item = prepare(record, path.parent.name, now)
                        if isinstance(item, str):
                            rejected[item] += 1
                            continue
                        payload = json.dumps((*item, name, digest, ordinal), ensure_ascii=False)
                        rows.append((item[7], wave, item[5][:10], item[5], payload, item[7]))
                    db.executemany(
                        """INSERT OR IGNORE INTO articles
                           SELECT ?,?,?,?,? WHERE NOT EXISTS
                           (SELECT 1 FROM baseline.candidates WHERE article_key=?)""",
                        rows,
                    )
                    db.execute(
                        "INSERT INTO files VALUES(?,?,?,?,?)",
                        (name, wave, digest, n, json.dumps(rejected)),
                    )
            report("scanning", remaining_files=len(pending) - offset - len(group))


def _export(db, folder, wave, report):
    daily = dict(
        db.execute(
            "SELECT day,count(*) FROM articles WHERE wave=? GROUP BY day ORDER BY day", (wave,)
        )
    )
    if not daily:
        report("idle")
        return None
    tmp = folder / f".{wave:06d}.pending"
    target = folder / f"{wave:06d}"
    (tmp / "input").mkdir(parents=True, exist_ok=True)
    checksums = {}
    rejected = Counter()
    total = 0
    for n, reasons in db.execute("SELECT n, rejected FROM files WHERE wave=?", (wave,)):
        total += n
        rejected.update(json.loads(reasons))
    for day, count in daily.items():
        path = tmp / "input" / f"{day}.parquet"
        cursor = db.execute(
            "SELECT payload FROM articles WHERE wave=? AND day=? ORDER BY published,article_key",
            (wave, day),
        )
        with pq.ParquetWriter(path, SCHEMA, compression="zstd") as writer:
            while rows := cursor.fetchmany(512):
                records = [dict(zip(FIELDS, json.loads(row[0]), strict=True)) for row in rows]
                writer.write_table(pa.Table.from_pylist(records, schema=SCHEMA))
        if pq.read_metadata(path).num_rows != count:
            raise ValueError(f"Bad daily export: {day}")
        checksums[day] = sha256(path.read_bytes()).hexdigest()
        if len(checksums) % 20 == 1:
            report("exporting", exported_days=len(checksums), days=len(daily))
    unique = sum(daily.values())
    atomic(
        tmp / "delta.json",
        dict(
            wave=wave,
            daily=daily,
            unique_articles=unique,
            checksums=checksums,
            input_rows=total,
            rejected=rejected,
            duplicate_keys=total - unique - sum(rejected.values()),
        ),
    )
    tmp.rename(target)
    report("queued", unique_articles=unique, days=len(daily))
    return target


def stage(root: Path, source: Path) -> Path | None:
    """Resume an interrupted scan. The directory rename is the commit point."""
    folder = root / "supplement"
    folder.mkdir(exist_ok=True, parents=True)
    queue = folder / "queue.sqlite"
    with writer_lock(queue), closing(sqlite3.connect(queue, uri=True)) as db:
        db.execute(
            "ATTACH DATABASE ? AS baseline",
            ((root / "local.sqlite").resolve().as_uri() + "?mode=ro",),
        )
        db.executescript("""
            PRAGMA main.journal_mode=WAL;
            PRAGMA main.synchronous=NORMAL;
            PRAGMA main.cache_size=-65536;
            PRAGMA baseline.cache_size=-114688;
            CREATE TABLE IF NOT EXISTS files(path TEXT PRIMARY KEY, wave, sha, n, rejected);
            CREATE TABLE IF NOT EXISTS articles(
                article_key TEXT PRIMARY KEY, wave, day, published, payload);
            CREATE INDEX IF NOT EXISTS by_day ON articles(wave,day,published,article_key);
        """)
        wave = 1
        while (folder / f"{wave:06d}" / "delta.json").is_file():
            wave += 1
        if (
            wave > 1
            and not db.execute("SELECT 1 FROM articles WHERE wave=?", (wave - 1,)).fetchone()
        ):
            raise ValueError("Missing queue ledger for published wave")
        captures = bronze_captures(source, supplement=True)

        def report(state, **details):
            atomic(
                folder / "staging.json",
                dict(
                    state=state,
                    wave=wave,
                    files=len(captures),
                    updated=datetime.now(timezone.utc).isoformat(),
                    **details,
                ),
            )

        _scan(db, captures, wave, report)
        return _export(db, folder, wave, report)
