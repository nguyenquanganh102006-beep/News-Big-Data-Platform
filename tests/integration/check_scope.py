"""Replay the frozen 32-observation sweep on a private MongoDB head.

Both readers see the same revision. Only the archived source ChangeSet advances
the temporary store, and only after both L2 proposals agree with that revision.
Wall timings exclude HDFS fixture loading, BSON accounting and replay commits.
"""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import re
from time import perf_counter_ns
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from bson import BSON
import polars as pl

from news_platform.matching import kernel as a2_kernel
from news_platform.database import gold as gold
from news_platform.database import scoped as scoped
from news_platform.storage.integrity import extract
from news_platform.streaming.relay import mongo
from news_platform.storage.medallion import Medallion, digest, json_bytes


def load_silver(storage, change):
    (catalog,) = change["upserts"]["catalog"]
    path = catalog["silver_manifest"]
    if not path.startswith("silver/stream/") or not path.endswith(".manifest.json"):
        raise ValueError("Expected an immutable stream Silver manifest")
    manifest = json.loads(storage.hdfs.read(path))
    if manifest["path"] != path.removesuffix(".manifest.json") + ".orc":
        raise ValueError("Silver path mismatch")
    source, message_id, _ = change["operation_id"].split("-", 2)
    (row,) = (r for r in storage.rows(manifest) if r["message_id"] == message_id)
    if (
        source != "stream"
        or change["source"] != source
        or row["article_key"] != catalog["_id"]
        or row["bronze_reference"] != catalog["bronze_reference"]
        or int(row["bronze_reference"].rsplit("#", 1)[1]) != change["_id"] - 1
        or row["input_fingerprint"] != catalog["raw_fingerprint"]
    ):
        raise ValueError("Mismatched article provenance")
    del row["message_id"], row["bronze_reference"]
    if any(
        field not in catalog or json_bytes(value) != json_bytes(catalog[field])
        for field, value in row.items()
    ):
        raise ValueError("Silver disagrees with committed catalog")
    row["published_at"] = datetime.fromisoformat(row["published_at"]).astimezone(timezone.utc)
    frame = pl.DataFrame([row], infer_schema_length=None)
    if a2_kernel.portable(frame.row(0, named=True)) != a2_kernel.portable(row):
        raise ValueError("Changed Silver values while materializing the frame")
    return catalog["_id"], SimpleNamespace(silver=frame, previous=None), manifest["sha256"]


def mutation_hash(upserts, deletes):
    # Preserve IDs, numeric types, all matching and aggregation evidence, and
    # review state. The Mongo revision and operational clocks differ by design.
    groups = {}
    for table in a2_kernel.TABLES:
        rows = {doc["_id"]: a2_kernel.public(doc) for doc in upserts.get(table, ())}
        if len(rows) != len(upserts.get(table, ())):
            raise ValueError("Duplicate mutation")
        groups[table] = [rows, sorted(deletes.get(table, ()))]
    return digest(json_bytes(groups))


def measure(store, mode, key, prepared, expected_head):
    start = perf_counter_ns()
    if mode == "full":
        head, snapshot = store.snapshot(article_key=key)
    else:
        head, snapshot = scoped.stream_snapshot(store, key, prepared)
    read_ns = perf_counter_ns() - start
    if head != expected_head:
        raise ValueError("Snapshot moved during paired read")
    docs = [doc for group in snapshot.values() for doc in group]
    metrics = {
        "documents": len(docs),
        "bson_bytes": sum(len(BSON.encode(doc)) for doc in docs),
        "read_ns": read_ns,
        "preparation_ns": 0,
        "proposal_ns": 0,
        "skipped": 0,
    }

    @contextmanager
    def timer(name):
        begin = perf_counter_ns()
        try:
            yield {}
        finally:
            if name == "matching_preparation":
                metrics["preparation_ns"] += perf_counter_ns() - begin

    with patch.object(a2_kernel, "stage", timer):
        start = perf_counter_ns()
        if mode == "scoped" and scoped.no_match_needed(snapshot, prepared):
            upserts, deletes = {}, {}
            metrics["skipped"] = 1
        else:
            # Default settings select the production semantic model.
            upserts, deletes = a2_kernel.propose_gold(snapshot, prepared.silver, 4)
        metrics["proposal_ns"] = perf_counter_ns() - start
    return mutation_hash(upserts, deletes), metrics


def replay(source, storage, store):
    if source.head.find_one({"_id": "gold"})["revision"] != 32:
        raise ValueError("Expected a frozen 32-observation pilot")
    rows, keys = [], set()
    for header in source.revisions.find().sort("_id", 1):
        change = gold.read_outbox(source, header)
        index = len(rows)
        if change["_id"] != index + 1:
            raise ValueError("Non-contiguous source revisions")
        key, prepared, checksum = load_silver(storage, change)
        if key in keys:
            raise ValueError("Expected unique pilot observations")
        keys.add(key)
        expected = mutation_hash(change["upserts"], change["deletes"])
        order = ["full", "scoped"] if index % 2 == 0 else ["scoped", "full"]
        row = {
            "head": index,
            "order": order,
            "silver_sha256": checksum,
            "mutation_sha256": expected,
            "accident": prepared.silver["accident_label"].item() == "accident",
        }
        for mode in order:
            actual, row[mode] = measure(store, mode, key, prepared, index)
            if actual != expected:
                raise AssertionError(f"{mode} differs from archived A2 at revision {index + 1}")
        revision = store.commit(
            change["operation_id"],
            index,
            change["upserts"],
            change["deletes"],
            source=change["source"],
        )
        if revision != index + 1:
            raise ValueError("Unexpected replay revision")
        rows.append(row)
    if len(rows) != 32 or not any(row["accident"] for row in rows):
        raise ValueError("Missing pilot observations or accident cases")
    original = extract(source)
    if original["revision"] != 32 or original != extract(store.db):
        raise AssertionError("Replayed Gold or ChangeSets differ from the frozen source")
    totals = {
        mode: {metric: sum(row[mode][metric] for row in rows) for metric in rows[0][mode]}
        for mode in ("full", "scoped")
    }
    return {
        "status": "passed",
        "database": source.name,
        "window_hours": 4,
        "revision": 32,
        "counts": original["counts"],
        "gold_and_outbox_verified": True,
        "read_scope": "BSON payload excluding revision fence and transport headers",
        "timing": "alternating first reader, shared caches, preparation included in proposal",
        "totals": totals,
        "rows": rows,
    }


def verify(database):
    if not re.fullmatch(r"sweep77_[a-f0-9]{16}", database):
        raise ValueError("Only a disposable sweep database is accepted")
    storage = Medallion()
    if storage.hdfs.root != "/" + database:
        raise ValueError("PHASE7_HDFS_ROOT must match the sweep namespace")
    client, _ = mongo()
    name = "phase77_scope_" + uuid4().hex
    try:
        store = gold.GoldStore(client[name])
        store.initialize()
        # Count BSON once outside timed reads, even in a profiling container.
        with patch.object(gold, "ENABLED", False), patch.object(scoped, "ENABLED", False):
            return replay(client[database], storage, store)
    finally:
        client.drop_database(name)
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--isolated", action="store_true", required=True)
    args = parser.parse_args()
    print(json.dumps(verify(args.database), sort_keys=True, allow_nan=False))
