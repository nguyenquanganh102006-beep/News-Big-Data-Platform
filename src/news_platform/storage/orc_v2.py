"""Version 2 of the Phase 7 ORC physical layout, for JSON-compatible rows.

The timestamp is a query projection. Its source text remains authoritative for
lossless replay, including offsets and malformed RSS dates. Explicit nulls and
unexpected types go in the extension object, while absent fields stay absent.
Raw Bronze is retained independently of the promoted columns. Historical
row_json shards belong to the v1 reader in storage.py.
"""

import json
import os
from pathlib import Path

import pyarrow as pa
from pyarrow import orc


VERSION = 2
_STRING = pa.string()
_LIST = pa.list_(pa.string())
_TIMESTAMP = pa.timestamp("ns", tz="UTC")


def _strings(names):
    return dict.fromkeys(names.split(), _STRING)


_BASE = _strings(
    "article_key source language pub_date title description content link normalized_url "
    "system_created_at feed_url"
)
_FEATURES = {
    **_strings(
        "processing_version input_fingerprint bronze_reference message_id "
        "accident_label filter_reason filter_version filter_evidence extraction_version "
        "extraction_evidence evidence_json duplicate_status duplicate_of_article_key "
        "duplicate_algorithm country region province district city ward road location "
        "incident_date incident_time_text"
    ),
    "is_duplicate": pa.bool_(),
    "duplicate_similarity": pa.float64(),
    "late_arrival": pa.bool_(),
    "injuries": pa.int64(),
    "fatalities": pa.int64(),
    "vehicles": _LIST,
    "incident_types": _LIST,
    "review_reasons": _LIST,
}
_GOLD = {
    **_strings(
        "_id collection event_id anchor_article_key decision status raw_fingerprint "
        "silver_manifest feature_manifest operation_id committed_at"
    ),
    "revision": pa.int64(),
    "article_count": pa.int64(),
    "total_fatalities": pa.int64(),
    "total_injuries": pa.int64(),
}
_COLUMNS = {
    "bronze": _BASE,
    "silver/stream": {**_BASE, **_FEATURES},
    "silver/batch": {**_BASE, **_FEATURES},
    "gold": {**_BASE, **_FEATURES, **_GOLD},
}


def schema(layer):
    if layer not in _COLUMNS:
        raise ValueError(f"Unknown Medallion layer: {layer}")
    return pa.schema(
        {
            "_schema_version": pa.int16(),
            "_layer": _STRING,
            "published_at": _TIMESTAMP,
            "published_text": _STRING,
            **_COLUMNS[layer],
            **({"raw_payload": _STRING} if layer == "bronze" else {"extras_json": _STRING}),
        }
    )


def _timezone_db():
    # Arrow's ORC writer needs IANA GMT even for a UTC timestamp on Windows.
    if os.name == "nt" and not os.environ.get("TZDIR"):
        import tzdata

        os.environ.setdefault("TZDIR", str(Path(tzdata.__file__).parent / "zoneinfo"))


def _json(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    )


def _fits(value, kind):
    if kind == _STRING:
        return isinstance(value, str)
    if kind == _LIST:
        return isinstance(value, list) and all(x is None or isinstance(x, str) for x in value)
    if kind == pa.int64():
        return type(value) is int and -(1 << 63) <= value < (1 << 63)
    if kind == pa.float64():
        return type(value) is float
    return type(value) is bool


def _publication(row):
    from news_platform.preprocessing.rss_generic import parse_rss_date

    for key in ("published_at", "pub_date"):
        if isinstance(row.get(key), str):
            try:
                stamp = parse_rss_date(row[key])
            except (OverflowError, ValueError):
                continue
            # The physical timestamp uses nanoseconds. Never wrap an outlier.
            if stamp is not None and 1678 <= stamp.year <= 2261:
                return stamp
    return None


def _physical(layer, row):
    if not isinstance(row, dict):
        raise ValueError("Expected an article or snapshot object")
    result = {"_schema_version": VERSION, "_layer": layer, "published_at": _publication(row)}
    fields = _COLUMNS[layer]
    extras = {}
    for key, value in row.items():
        if key == "published_at" and isinstance(value, str):
            result["published_text"] = value
        elif key in fields and _fits(value, fields[key]):
            result[key] = value
        else:
            extras[key] = value
    if layer == "bronze":
        result["raw_payload"] = _json(row)
    elif extras:
        result["extras_json"] = _json(extras)
    return result


def encode(layer, rows):
    """Serialize a nonempty immutable shard using the layer's fixed schema."""
    layout = schema(layer)
    _timezone_db()
    values = [_physical(layer, row) for row in rows]
    if not values:
        raise ValueError("An ORC shard cannot be empty")
    table = pa.Table.from_pylist(values, schema=layout)
    sink = pa.BufferOutputStream()
    orc.write_table(table, sink, compression="snappy")
    return sink.getvalue().to_pybytes()


def decode(layer, data):
    """Read a v2 shard without synthesizing fields or rewriting historical rows."""
    layout = schema(layer)
    _timezone_db()
    shard = orc.ORCFile(pa.BufferReader(data))
    if not shard.schema.equals(layout) or shard.compression != "SNAPPY" or not shard.nrows:
        raise ValueError("Unexpected ORC v2 schema, codec or empty file")
    columns = ["_schema_version", "_layer"]
    if layer == "bronze":
        columns.append("raw_payload")
    else:
        columns.extend(["published_text", "extras_json", *_COLUMNS[layer]])
    rows = []
    for record in shard.read(columns=columns).to_pylist():
        if record["_schema_version"] != VERSION or record["_layer"] != layer:
            raise ValueError("Unexpected ORC version or layer")
        if layer == "bronze":
            row = json.loads(record["raw_payload"])
        else:
            row = {key: record[key] for key in _COLUMNS[layer] if record[key] is not None}
            if record["published_text"] is not None:
                row["published_at"] = record["published_text"]
            extras = json.loads(record["extras_json"] or "{}")
            if not isinstance(extras, dict) or row.keys() & extras.keys():
                raise ValueError("Conflicting ORC extension fields")
            row.update(extras)
        if not isinstance(row, dict):
            raise ValueError("Expected an article or snapshot object")
        rows.append(row)
    return rows
