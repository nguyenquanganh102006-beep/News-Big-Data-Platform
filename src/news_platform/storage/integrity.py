"""Read-only Phase 7.7 Gold oracle for equivalent isolated benchmark runs.

Only generated SQL clocks, commit time, operation IDs and physical shard names
can vary freely. Bronze ordinal and partition, publication/observation times,
article/event IDs, full evidence payloads and processing versions remain exact.
Late flags and body-fetch metadata have separate, mandatory comparisons.
Physical paths and operation IDs retain independent audit hashes.
"""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re

from pymongo import MongoClient

from news_platform.database.gold import TABLES, read_outbox


CLOCKS = {"created_at", "updated_at", "assigned_at", "ingested_at"}
PATHS = {"bronze_reference", "silver_manifest", "feature_manifest"}


def timestamp(value):
    if not isinstance(value, datetime):
        raise TypeError(type(value).__name__)
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def encoded(value):
    return (
        json.dumps(
            value,
            default=timestamp,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode()
        + b"\n"
    )


class Digests:
    def __init__(self):
        self.values = defaultdict(sha256)

    def add(self, field, value):
        self.values[field].update(encoded(value))

    def row(self, table, doc, revision=None):
        key = (revision, doc["_id"])
        for field, value in doc.items():
            if field in CLOCKS:
                continue
            group = "business"
            if field in PATHS:
                self.add(f"physical.{table}.{field}", (key, value))
                if isinstance(value, str):
                    value = re.sub(
                        r"/[0-9a-f]{64}\.manifest\.json(?=#\d+$|$)", "/<shard>.manifest.json", value
                    )
                group = "provenance"
            elif field == "late_arrival":
                group = "late"
            elif field.startswith("body_fetch_"):
                group = "body_fetch"
            self.add(f"{group}.{table}.{field}", (key, value))

    def result(self):
        return {name: h.hexdigest() for name, h in sorted(self.values.items())}


def extract(db):
    def head():
        return db.head.find_one({"_id": "gold"})["revision"]

    start = head()
    if start <= 0:
        raise ValueError("Cannot certify an empty benchmark")
    expected = {name: {} for name in TABLES}
    history, current = Digests(), Digests()
    sources, status = Counter(), Counter()
    late = last = 0
    for header in db.revisions.find().sort("_id", 1):
        change = read_outbox(db, header)
        if change["_id"] != last + 1:
            raise ValueError("Outbox revision gap")
        last += 1
        sources[change["source"]] += 1
        history.add("physical.operation_id", (last, change["operation_id"]))
        history.add(
            "changeset",
            {
                k: v
                for k, v in change.items()
                if k not in {"operation_id", "committed_at", "upserts", "deletes"}
            },
        )
        for table, docs in sorted(change["upserts"].items()):
            for doc in sorted(docs, key=lambda row: row["_id"]):
                if doc["revision"] != last:
                    raise ValueError("Wrong document revision")
                history.row(table, doc, last)
                expected[table][doc["_id"]] = sha256(encoded(doc)).digest()
        for table, keys in sorted(change["deletes"].items()):
            for key in sorted(keys):
                history.add("deletes", (last, table, key))
                expected[table].pop(key, None)
    counts = {name: len(rows) for name, rows in expected.items()}
    for table in TABLES:
        for doc in db[table].find().sort("_id", 1):
            if expected[table].pop(doc["_id"], None) != sha256(encoded(doc)).digest():
                raise ValueError(f"{table} differs from outbox replay")
            current.row(table, doc)
            if table == "catalog":
                late += int(bool(doc.get("late_arrival")))
                status[str(doc.get("body_fetch_status"))] += 1
        if expected[table]:
            raise ValueError(f"Missing {table} after outbox replay")
    if head() != start or last != start:
        raise ValueError("Unstable head or incomplete outbox")
    return {
        "schema": 1,
        "revision": start,
        "counts": counts,
        "sources": dict(sources),
        "late": late,
        "body_fetch": dict(status),
        "outbox_replay": "verified",
        "collections": current.result(),
        "outbox": history.result(),
    }


def compare(before, after):
    differences, physical = [], []
    for group in ("collections", "outbox"):
        a, b = before[group], after[group]
        for key in sorted(a.keys() | b.keys()):
            if a.get(key) != b.get(key):
                bucket = physical if key.startswith("physical.") else differences
                bucket.append(group + "." + key)
    for field in ("schema", "revision", "counts", "sources", "late", "body_fetch", "outbox_replay"):
        if before[field] != after[field]:
            differences.append(field)
    return {"passed": not differences, "differences": differences, "physical": physical}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--compare", type=Path)
    args = parser.parse_args()
    with MongoClient(args.uri, serverSelectionTimeoutMS=5000) as client:
        report = extract(client[args.database])
    if args.compare:
        report["comparison"] = compare(json.loads(args.compare.read_bytes()), report)
    args.output.parent.mkdir(exist_ok=True, parents=True)
    with args.output.open("x", encoding="utf8") as out:
        json.dump(report, out, indent=2, sort_keys=True)
        out.write("\n")
    print(json.dumps(report.get("comparison", report["counts"])))
    if args.compare and not report["comparison"]["passed"]:
        raise SystemExit(1)
