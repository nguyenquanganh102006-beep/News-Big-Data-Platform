"""Transactional MongoDB Gold and its revision outbox."""

from datetime import datetime, timezone
from hashlib import sha256

from bson import BSON
from pymongo import ReplaceOne
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern
from news_platform.common.telemetry import ENABLED, stage

TABLES = ("events", "articles", "links", "reviews", "catalog", "extracted")
CHUNK_BYTES = 8 * 1024**2


def write_outbox(db, change, session):
    payload = BSON.encode(change)
    if len(payload) <= CHUNK_BYTES:
        db.revisions.insert_one(change, session=session)
        return
    header = {k: change[k] for k in ("_id", "source", "operation_id", "committed_at")}
    header["sha256"] = sha256(payload).hexdigest()
    header["chunks"] = (len(payload) + CHUNK_BYTES - 1) // CHUNK_BYTES
    for number, start in enumerate(range(0, len(payload), CHUNK_BYTES)):
        db.revision_chunks.insert_one(
            {"_id": f"{change['_id']}:{number}", "payload": payload[start : start + CHUNK_BYTES]},
            session=session,
        )
    db.revisions.insert_one(header, session=session)


def read_outbox(db, header):
    if "chunks" not in header:
        return header
    pieces = []
    for number in range(header["chunks"]):
        part = db.revision_chunks.find_one({"_id": f"{header['_id']}:{number}"})
        if not part:
            raise ValueError("Missing chunk in Gold outbox")
        pieces.append(part["payload"])
    payload = b"".join(pieces)
    if sha256(payload).hexdigest() != header["sha256"]:
        raise ValueError("Damaged Gold outbox")
    change = BSON(payload).decode(codec_options=db.codec_options)
    if any(change[k] != header[k] for k in ("_id", "source", "operation_id", "committed_at")):
        raise ValueError("Gold outbox header mismatch")
    return change


class RevisionConflict(RuntimeError):
    """The caller must recompute against a fresh snapshot."""


class GoldStore:
    def __init__(self, database):
        self.db = database

    def initialize(self):
        from pymongo.errors import CollectionInvalid

        for name in (*TABLES, "head", "revisions", "revision_chunks"):
            try:
                self.db.create_collection(name)
            except CollectionInvalid:
                if name not in self.db.list_collection_names():
                    raise
        self.db.revisions.create_index("operation_id", unique=True)
        self.db.links.create_index("event_id")
        self.db.events.create_index([("country", 1), ("first_published_at", 1)])
        self.db.events.create_index([("first_published_at", -1), ("_id", 1)])
        self.db.catalog.create_index([("is_duplicate", 1), ("accident_label", 1)])
        self.db.events.create_index([("province", 1), ("anchor_published_at", 1)])
        self.db.articles.create_index([("source", 1), ("published_at", 1)])
        self.db.head.update_one({"_id": "gold"}, {"$setOnInsert": {"revision": 0}}, upsert=True)

    def _transaction(self, action):
        with self.db.client.start_session() as session:
            return session.with_transaction(
                action,
                read_concern=ReadConcern("snapshot"),
                write_concern=WriteConcern(w="majority", j=True),
            )

    def snapshot(self, *, article_key=None, input_keys=None):
        if article_key is not None and input_keys is not None:
            raise ValueError("Specify a single article or a batch input set")
        predicate = (
            {"_id": {"$in": list(input_keys)}}
            if input_keys is not None
            else {"_id": article_key}
            if article_key is not None
            else {}
        )

        def read(session):
            head = self.db.head.find_one({"_id": "gold"}, session=session)
            if head is None:
                raise RuntimeError("GoldStore has not been initialized")
            return head["revision"], {
                name: list(
                    self.db[name].find(
                        predicate if name in {"catalog", "extracted"} else {}, session=session
                    )
                )
                for name in TABLES
            }

        with stage("gold_snapshot") as metrics:
            revision, rows = self._transaction(read)
            metrics["documents"] = sum(map(len, rows.values()))
        if ENABLED:
            # Logical BSON payload only, excluding the revision fence, command
            # headers and transport compression. Keep instrumentation CPU and
            # latency out of the MongoDB read timing.
            with stage("snapshot_accounting") as accounting:
                accounting["bson_bytes"] = sum(
                    len(BSON.encode(row)) for records in rows.values() for row in records
                )
        return revision, rows

    def commit(self, operation_id, expected_revision, upserts, deletes, *, source):
        if not operation_id or source not in {"stream", "batch"} or expected_revision < 0:
            raise ValueError("Operation ID, revision and source are required")
        if (set(upserts) | set(deletes)) - set(TABLES):
            raise ValueError("Unknown Gold collection")
        revision = expected_revision + 1
        documents = {
            name: [dict(row, revision=revision) for row in rows] for name, rows in upserts.items()
        }
        removals = {name: list(keys) for name, keys in deletes.items()}
        for name in set(documents) | set(removals):
            keys = [row["_id"] for row in documents.get(name, [])]
            keys.extend(removals.get(name, []))
            if not all(isinstance(key, str) and key for key in keys) or len(keys) != len(set(keys)):
                raise ValueError(f"Invalid or repeated document ID in {name}")
        change = dict(
            _id=revision,
            operation_id=operation_id,
            source=source,
            committed_at=datetime.now(timezone.utc),
            upserts=documents,
            deletes=removals,
        )

        def apply(session):
            previous = self.db.revisions.find_one({"operation_id": operation_id}, session=session)
            if previous is not None:
                if previous["source"] != source:
                    raise ValueError("Operation ID belongs to another source")
                return previous["_id"]
            matched = self.db.head.update_one(
                {"_id": "gold", "revision": expected_revision},
                {"$set": {"revision": revision}},
                session=session,
            )
            if not matched.matched_count:
                raise RevisionConflict(f"Gold revision {expected_revision} is stale")
            changed_links = {row["_id"]: row["event_id"] for row in documents.get("links", [])}
            changed_links.update(dict.fromkeys(removals.get("links", [])))
            if changed_links:
                old_links = {
                    row["_id"]: row["event_id"]
                    for row in self.db.links.find(
                        {"_id": {"$in": list(changed_links)}}, {"event_id": 1}, session=session
                    )
                }
                change["membership_changes"] = [
                    {"article_key": key, "before": old_links.get(key), "after": target}
                    for key, target in sorted(changed_links.items())
                    if old_links.get(key) != target
                ]
            for name, rows in documents.items():
                if rows:
                    self.db[name].bulk_write(
                        [ReplaceOne({"_id": row["_id"]}, row, upsert=True) for row in rows],
                        session=session,
                    )
            for name, keys in removals.items():
                if keys:
                    self.db[name].delete_many({"_id": {"$in": keys}}, session=session)
            write_outbox(self.db, change, session)
            return revision

        with stage("gold_transaction") as metrics:
            try:
                return self._transaction(apply)
            except RevisionConflict:
                metrics["revision_conflicts"] = 1
                raise
