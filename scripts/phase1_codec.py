"""Storage-only layouts and lossless encodings of Phase 0.2 observations."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import re

import pyarrow as pa
import pyarrow.orc as orc
import pyarrow.parquet as pq


IDENTITY = ("id", "article_key", "url_id", "published_at", "captured_at", "language")
ARTICLE = ("source", "link", "title", "description", "content", "pub_date")
SCHEMA = pa.schema([(key, pa.string()) for key in (*IDENTITY, *ARTICLE, "metadata")])
CODECS = {"parquet": "snappy", "orc": "snappy", "jsonl": "none"}


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":"))


def _flat(row):
    if row.keys() != {*IDENTITY, "article"}:
        raise ValueError("Unexpected Phase 0.2 observation fields")
    flat = {key: row[key] for key in IDENTITY}
    extra = row["article"].copy()
    for key in ARTICLE:
        # Non-text values (including explicit null) stay in the residual JSON
        # so that absent and null keys are distinct after decoding.
        flat[key] = extra.pop(key) if isinstance(extra.get(key), str) else None
    flat["metadata"] = _json(extra)
    return flat


def _restore(flat):
    article = json.loads(flat.pop("metadata"))
    for key in ARTICLE:
        value = flat.pop(key)
        if value is not None:
            article[key] = value
    flat["article"] = article
    return flat


def encode(rows, fmt):
    """Encode the same flat UTF-8 schema in all three formats."""
    if fmt not in CODECS:
        raise ValueError(fmt)
    if fmt == "jsonl":
        return b"".join((_json(_flat(row)) + "\n").encode("utf8") for row in rows)
    table = pa.Table.from_pylist([_flat(row) for row in rows], schema=SCHEMA)
    sink = pa.BufferOutputStream()
    writer = pq.write_table if fmt == "parquet" else orc.write_table
    writer(table, sink, compression=CODECS[fmt])
    return sink.getvalue().to_pybytes()


def decode(blob, fmt):
    """Materialize logical rows, independent of the on-disk format."""
    if fmt == "jsonl":
        return [_restore(json.loads(line)) for line in blob.splitlines()]
    source = pa.BufferReader(blob)
    if fmt == "parquet":
        table = pq.ParquetFile(source).read(use_threads=False)
    elif fmt == "orc":
        table = orc.ORCFile(source).read()
    else:
        raise ValueError(fmt)
    return [_restore(row) for row in table.to_pylist()]


def layout(rows, mode):
    """Group one committed batch. Caller supplies a unique directory per batch."""
    if mode not in {"small", "compact", "day", "hour"}:
        raise ValueError(mode)
    groups = defaultdict(list)
    for row in rows:
        if mode == "small":
            key = row["id"].rsplit(":", 1)[0]
        elif mode == "compact":
            key = ""
        else:
            stamp = row["published_at"]  # Phase 0.2 canonical UTC ISO string
            key = "day=" + stamp[:10]
            if mode == "hour":
                key += "/hour=" + stamp[11:13]
        groups[key].append(row)
    for i, key in enumerate(sorted(groups)):
        stem = f"part-{i:05d}"
        if mode in {"day", "hour"}:
            stem = key + "/" + stem
        yield stem, groups[key]


def _utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def overlaps(stem, start, end):
    """Prune only whole UTC partitions disjoint from [start, end)."""
    match = re.search(r"(?:^|/)day=(\d{4}-\d{2}-\d{2})(?:/hour=(\d{2}))?/", stem)
    if not match:
        return True
    day, hour = match.groups()
    first = _utc(day + "T" + (hour or "00") + ":00:00")
    last = first + timedelta(hours=1 if hour else 24)
    return first < _utc(end) and last > _utc(start)
