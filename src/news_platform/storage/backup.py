"""Revision-pinned MongoDB snapshot on HDFS and isolated recovery checks.

Export first spools a MongoDB snapshot to private temporary files. Network ORC
publication takes place outside the snapshot session. Only a final, immutable,
content-addressed snapshot descriptor makes the group discoverable.
"""

import argparse
from base64 import b64decode, b64encode
from collections import defaultdict
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from uuid import uuid4

from bson import BSON, decode_file_iter
from pymongo.write_concern import WriteConcern
import requests

from news_platform.database.gold import GoldStore, TABLES, read_outbox
from news_platform.storage.integrity import compare, extract
from news_platform.streaming.relay import mongo
from news_platform.storage.medallion import Medallion, digest, json_bytes


COLLECTIONS = (
    *TABLES,
    "revisions",
    "revision_chunks",
    "batch_schedule",
    "relay_receipts",
    "quarantine_receipts",
    "head",
)
CHUNK = 512 * 1024
SHARD_BYTES = 4 * 1024 * 1024
PREFIX = "backups/gold/v1"
SILVER = re.compile(
    r"silver/(stream/\d{4}-\d{2}-\d{2}/\d{2}|batch/\d{4}-\d{2}-\d{2})/[a-f0-9]{64}\.manifest\.json"
)


class _Pinned:
    """Bind the stock profile_oracle and read_outbox reads to one Mongo session."""

    def __init__(self, db, session):
        self.codec_options = db.codec_options
        self.collections = {name: _Collection(db[name], session) for name in COLLECTIONS}
        self.head = self["head"]
        self.revisions = self["revisions"]
        self.revision_chunks = self["revision_chunks"]

    def __getitem__(self, name):
        return self.collections[name]


class _Collection:
    def __init__(self, collection, session):
        self.collection, self.session = collection, session

    def find(self):
        return self.collection.find({}, session=self.session)

    def find_one(self, query):
        return self.collection.find_one(query, session=self.session)


def _record_refs(refs, change):
    for row in change["upserts"].get("catalog", []):
        key = row["_id"]
        for field in ("silver_manifest", "feature_manifest"):
            if path := row.get(field):
                if not SILVER.fullmatch(path):
                    raise ValueError("Unsafe Silver manifest reference")
                refs[path][key] = row.get("raw_fingerprint")
        # Batch catalog updates retain stream references. Recover the separate
        # batch shard by the operation ID and UTC publication partition.
        if change["source"] == "batch" and re.fullmatch(
            "batch-[a-f0-9]{64}", change["operation_id"]
        ):
            day = row["published_at"][:10]
            refs[f"batch:{day}:{change['operation_id']}"][key] = row["input_fingerprint"]


def _resolve(storage, reference):
    if not reference.startswith("batch:"):
        return reference
    _, day, operation = reference.split(":")
    for token in ("v2:" + operation, operation):
        path = f"silver/batch/{day}/{digest(token.encode())}.manifest.json"
        if not SILVER.fullmatch(path):
            raise ValueError("Invalid Silver date")
        try:
            manifest = json.loads(storage.hdfs.read(path))
        except FileNotFoundError:
            continue
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code != 404:
                raise
            continue
        if manifest["observation"] != operation:
            raise ValueError("Wrong batch operation")
        return path
    raise ValueError("Missing Silver batch manifest")


def _silver_index(storage, refs):
    """Verify one ORC read per group and record each referenced member's ordinal."""
    for ref in sorted(refs):
        path = _resolve(storage, ref)
        raw = storage.hdfs.read(path)
        manifest = json.loads(raw)
        if (
            manifest["path"] != path.removesuffix(".manifest.json") + ".orc"
            or manifest["format"] != "orc+snappy"
            or (manifest["schema_version"] == 2 and not path.startswith(manifest["layer"] + "/"))
        ):
            raise ValueError("Invalid Silver manifest")
        members = {}
        for ordinal, row in enumerate(storage.rows(manifest)):
            key = row["article_key"]
            if key not in refs[ref]:
                continue  # a grouped Silver publish can precede more Gold commits
            fingerprint = refs[ref][key]
            if key in members or (
                fingerprint is not None and row["input_fingerprint"] != fingerprint
            ):
                raise ValueError("Silver key collision or changed fingerprint")
            members[key] = {
                "ordinal": ordinal,
                "row_sha256": digest(json_bytes(row)),
                "processing_version": row.get("processing_version"),
            }
        if members.keys() != refs[ref].keys():
            raise ValueError("Missing referenced Silver member")
        yield {
            "manifest": path,
            "manifest_sha256": digest(raw),
            "orc_sha256": manifest["sha256"],
            "members": members,
        }


def _capture(db, folder):
    refs = defaultdict(dict)
    with db.client.start_session(snapshot=True) as session:
        pinned = _Pinned(db, session)
        oracle = extract(pinned)
        for table in COLLECTIONS:
            with (folder / table).open("xb") as out:
                for doc in pinned[table].find().sort("_id", 1):
                    out.write(BSON.encode(doc))
                    if table == "revisions":
                        _record_refs(refs, read_outbox(pinned, doc))
    return oracle, refs


def _parts(table, doc, encoded):
    metadata = {
        "collection": table,
        "_id": str(doc["_id"]),
        "bson_sha256": digest(encoded),
        "parts": (len(encoded) + CHUNK - 1) // CHUNK,
    }
    for field in (
        "article_key",
        "event_id",
        "anchor_article_key",
        "source",
        "published_at",
        "language",
        "revision",
        "article_count",
        "total_fatalities",
        "total_injuries",
        "input_fingerprint",
        "processing_version",
        "accident_label",
        "decision",
        "status",
        "operation_id",
        "committed_at",
        "bronze_reference",
        "silver_manifest",
        "feature_manifest",
        "raw_fingerprint",
        "title",
        "content",
        "normalized_url",
    ):
        value = doc.get(field)
        if isinstance(value, datetime):
            metadata[field] = value.isoformat()
        elif isinstance(value, (str, int)):
            metadata[field] = value
    for part, start in enumerate(range(0, len(encoded), CHUNK)):
        yield dict(
            metadata,
            part=part,
            bson_base64=b64encode(encoded[start : start + CHUNK]).decode("ascii"),
        )


def _export_table(storage, table, path, revision):
    shards, pending = [], []
    size = count = 0
    checksum = sha256()

    def flush():
        observation = digest(json_bytes(pending))
        key = storage.publish("gold", f"snapshots/{revision}/{table}", observation, pending)
        shards.append({"path": key, "sha256": digest(storage.hdfs.read(key))})
        pending.clear()

    with path.open("rb") as stream:
        for doc in decode_file_iter(stream):
            raw = BSON.encode(doc)
            checksum.update(raw)
            count += 1
            for part in _parts(table, doc, raw):
                pending.append(part)
                size += len(part["bson_base64"])
                if size >= SHARD_BYTES or len(pending) >= 1024:
                    flush()
                    size = 0
    if pending:
        flush()
    return {"documents": count, "bson_sha256": checksum.hexdigest(), "shards": shards}


def export_snapshot(db, storage):
    """Return an immutable descriptor path. No snapshot is exported on an empty Gold."""
    with TemporaryDirectory(prefix="phase77-gold-") as directory:
        folder = Path(directory)
        oracle, refs = _capture(db, folder)
        revision = oracle["revision"]
        index = json_bytes(list(_silver_index(storage, refs)))
        index_key = f"{PREFIX}/{revision}/{digest(index)}.silver.json"
        storage.hdfs.publish(index_key, index)
        tables = {key: _export_table(storage, key, folder / key, revision) for key in COLLECTIONS}
    payload = json_bytes(
        {
            "version": 1,
            "revision": revision,
            "oracle": oracle,
            "silver_index": index_key,
            "tables": tables,
        }
    )
    manifest = f"{PREFIX}/{revision}/{digest(payload)}.snapshot.json"
    storage.hdfs.publish(manifest, payload)
    return manifest


def _descriptor(storage, path):
    if not re.fullmatch(PREFIX + r"/[1-9]\d*/[0-9a-f]{64}\.snapshot\.json", path):
        raise ValueError("Expected a relative Gold snapshot descriptor path")
    raw = storage.hdfs.read(path)
    value = json.loads(raw)
    if (
        value["version"] != 1
        or value["revision"] != value["oracle"]["revision"]
        or path != f"{PREFIX}/{value['revision']}/{digest(raw)}.snapshot.json"
        or set(value["tables"]) != set(COLLECTIONS)
    ):
        raise ValueError("Unexpected snapshot schema or checksum")
    return value


def silver_index(storage, path):
    """Locate Silver members from HDFS alone. No live MongoDB catalog is required."""
    descriptor = _descriptor(storage, path)
    key = descriptor["silver_index"]
    prefix = f"{PREFIX}/{descriptor['revision']}/"
    if not re.fullmatch(prefix + r"[0-9a-f]{64}\.silver\.json", key):
        raise ValueError("Unexpected Silver index path")
    data = storage.hdfs.read(key)
    if key != f"{prefix}{digest(data)}.silver.json":
        raise ValueError("Silver index checksum mismatch")
    return json.loads(data)


def _documents(storage, descriptor, table):
    info = descriptor["tables"][table]
    prefix = f"gold/snapshots/{descriptor['revision']}/{table}/"
    partial, ordinal, count = bytearray(), 0, 0
    checksum = sha256()
    for ref in info["shards"]:
        path = ref["path"]
        if not re.fullmatch(prefix + r"[0-9a-f]{64}\.manifest\.json", path):
            raise ValueError("Invalid snapshot shard path")
        raw = storage.hdfs.read(path)
        manifest = json.loads(raw)
        if (
            digest(raw) != ref["sha256"]
            or manifest["schema_version"] != 2
            or manifest["layer"] != "gold"
            or manifest["path"] != path.removesuffix(".manifest.json") + ".orc"
        ):
            raise ValueError("Invalid snapshot shard manifest")
        for row in storage.rows(manifest):
            if row["collection"] != table or row["part"] != ordinal:
                raise ValueError("Unexpected document chunk")
            partial.extend(b64decode(row["bson_base64"], validate=True))
            ordinal += 1
            if ordinal == row["parts"]:
                if digest(partial) != row["bson_sha256"]:
                    raise ValueError("Damaged BSON document")
                doc = BSON(bytes(partial)).decode()
                if str(doc["_id"]) != row["_id"]:
                    raise ValueError("Wrong document identity")
                checksum.update(partial)
                partial.clear()
                ordinal = 0
                count += 1
                yield doc
    if ordinal or count != info["documents"] or checksum.hexdigest() != info["bson_sha256"]:
        raise ValueError(f"Incomplete collection {table}")


def _load(db, storage, descriptor):
    for table in COLLECTIONS:
        docs = _documents(storage, descriptor, table)
        if table == "head":
            (head,) = docs
            if head["_id"] != "gold" or head["revision"] != descriptor["revision"]:
                raise ValueError("Snapshot revision mismatch")
            if db.head.replace_one({"_id": "gold", "revision": 0}, head).matched_count != 1:
                raise ValueError("Restore target changed")
            continue
        batch, size = [], 0
        for doc in docs:
            batch.append(doc)
            size += len(BSON.encode(doc))
            if len(batch) >= 128 or size >= SHARD_BYTES:
                db[table].insert_many(batch)
                batch, size = [], 0
        if batch:
            db[table].insert_many(batch)


def _verify(db, storage, descriptor, index):
    """Check exact persisted BSON, semantic history and the independent Silver index."""
    for table in COLLECTIONS:
        checksum = sha256()
        for row in db[table].find().sort("_id", 1):
            checksum.update(BSON.encode(row))
        if checksum.hexdigest() != descriptor["tables"][table]["bson_sha256"]:
            raise ValueError(f"Restored BSON differs for {table}")
    actual = extract(db)
    comparison = compare(descriptor["oracle"], actual)
    if not comparison["passed"] or comparison["physical"]:
        raise ValueError("Restored Gold differs from the pinned source")
    refs = defaultdict(dict)
    for header in db.revisions.find().sort("_id", 1):
        _record_refs(refs, read_outbox(db, header))
    if list(_silver_index(storage, refs)) != index:
        raise ValueError("Restored Silver evidence differs from the archived index")
    return {
        "revision": actual["revision"],
        "counts": actual["counts"],
        "comparison": comparison,
        "silver_shards": len(index),
        "silver_members": sum(len(x["members"]) for x in index),
        "outbox_replay": actual["outbox_replay"],
        "verified_bson_collections": len(COLLECTIONS),
    }


def verify_restore(client, storage, manifest, *, retain=False):
    """Restore only into a fresh, randomly named scratch database, never a serving database."""
    descriptor = _descriptor(storage, manifest)
    index = silver_index(storage, manifest)
    name = "phase77_restore_" + uuid4().hex
    if name in client.list_database_names():
        raise RuntimeError("Scratch database already exists")
    db = client.get_database(name, write_concern=WriteConcern(w="majority", j=True))
    db.create_collection("restore_guard")
    retained = False
    try:
        GoldStore(db).initialize()
        _load(db, storage, descriptor)
        result = dict(_verify(db, storage, descriptor, index), manifest=manifest)
        if retain:
            db.drop_collection("restore_guard")
            result["restored_database"] = name
            retained = True
        else:
            result["temporary_database"] = name
        return result
    finally:
        if not retained:
            client.drop_database(name)


def daily(db, storage):
    """Run from a daily UTC scheduler. Record completion only after isolated recovery."""
    day = datetime.now(timezone.utc).date().isoformat()
    marker = f"{PREFIX}/daily/{day}.json"
    try:
        raw = storage.hdfs.read(marker)
    except FileNotFoundError:
        pass
    except requests.HTTPError as exc:
        if exc.response is None or exc.response.status_code != 404:
            raise
    else:
        manifest = json.loads(raw)["manifest"]
        return {
            "skipped": "already_verified",
            "manifest": manifest,
            "revision": _descriptor(storage, manifest)["revision"],
        }
    if not (db.head.find_one({"_id": "gold"}) or {}).get("revision"):
        return {"skipped": "empty_gold"}
    manifest = export_snapshot(db, storage)
    result = verify_restore(db.client, storage, manifest)
    storage.hdfs.publish(marker, json_bytes({"manifest": manifest}))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--export", action="store_true")
    mode.add_argument("--daily", action="store_true")
    mode.add_argument("--verify-restore", metavar="MANIFEST")
    parser.add_argument("--isolated", action="store_true")
    parser.add_argument(
        "--retain-verified",
        action="store_true",
        help="Keep the fresh UUID database only after all checks pass",
    )
    args = parser.parse_args()
    if args.retain_verified and not args.verify_restore:
        parser.error("--retain-verified requires --verify-restore")
    if (args.verify_restore or args.daily) and not args.isolated:
        parser.error("Verification requires --isolated")
    client, db = mongo()
    try:
        storage = Medallion()
        if args.daily:
            result = daily(db, storage)
        elif args.export:
            path = export_snapshot(db, storage)
            result = {"manifest": path, "revision": _descriptor(storage, path)["revision"]}
        else:
            result = verify_restore(
                client, storage, args.verify_restore, retain=args.retain_verified
            )
        print(json.dumps(result))
    finally:
        client.close()


if __name__ == "__main__":
    main()
