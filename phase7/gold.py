"""Transactional MongoDB Gold and its revision outbox."""
from datetime import datetime, timezone

from bson import BSON
from pymongo.read_concern import ReadConcern
from pymongo.write_concern import WriteConcern

TABLES = ("events", "articles", "links", "reviews", "catalog", "extracted")


class RevisionConflict(RuntimeError):
    """The caller must recompute against a fresh snapshot."""


class GoldStore:
    def __init__(self, database):
        self.db = database

    def initialize(self):
        from pymongo.errors import CollectionInvalid
        for name in (*TABLES, "head", "revisions"):
            try:
                self.db.create_collection(name)
            except CollectionInvalid:
                if name not in self.db.list_collection_names():
                    raise
        self.db.revisions.create_index("operation_id", unique=True)
        self.db.links.create_index("event_id")
        self.db.events.create_index([("country", 1), ("first_published_at", 1)])
        self.db.articles.create_index([("source", 1), ("published_at", 1)])
        self.db.head.update_one({"_id": "gold"}, {"$setOnInsert": {"revision": 0}}, upsert=True)

    def _transaction(self, action):
        with self.db.client.start_session() as session:
            return session.with_transaction(action, read_concern=ReadConcern("snapshot"),
                write_concern=WriteConcern(w="majority", j=True))

    def snapshot(self):
        def read(session):
            head = self.db.head.find_one({"_id": "gold"}, session=session)
            if head is None:
                raise RuntimeError("GoldStore has not been initialized")
            return head["revision"], {
                name: list(self.db[name].find({}, session=session)) for name in TABLES
            }
        return self._transaction(read)

    def commit(self, operation_id, expected_revision, upserts, deletes, *, source):
        if not operation_id or source not in {"stream", "batch"} or expected_revision < 0:
            raise ValueError("Operation ID, revision and source are required")
        if (set(upserts) | set(deletes)) - set(TABLES):
            raise ValueError("Unknown Gold collection")
        revision = expected_revision + 1
        documents = {
            name: [dict(row, revision=revision) for row in rows]
            for name, rows in upserts.items()
        }
        removals = {name: list(keys) for name, keys in deletes.items()}
        for name in set(documents) | set(removals):
            keys = [row["_id"] for row in documents.get(name, [])]
            keys.extend(removals.get(name, []))
            if not all(isinstance(key, str) and key for key in keys) or len(keys) != len(set(keys)):
                raise ValueError(f"Invalid or repeated document ID in {name}")
        change = dict(_id=revision, operation_id=operation_id, source=source,
            committed_at=datetime.now(timezone.utc), upserts=documents, deletes=removals)
        if len(BSON.encode(change)) >= 16 * 1024**2:
            raise ValueError("ChangeSet exceeds the MongoDB outbox document limit")

        def apply(session):
            previous = self.db.revisions.find_one({"operation_id": operation_id}, session=session)
            if previous is not None:
                if previous["source"] != source:
                    raise ValueError("Operation ID belongs to another source")
                return previous["_id"]
            matched = self.db.head.update_one(
                {"_id": "gold", "revision": expected_revision},
                {"$set": {"revision": revision}}, session=session,
            )
            if not matched.matched_count:
                raise RevisionConflict(f"Gold revision {expected_revision} is stale")
            for name, rows in documents.items():
                for row in rows:
                    self.db[name].replace_one({"_id": row["_id"]}, row, upsert=True, session=session)
            for name, keys in removals.items():
                if keys:
                    self.db[name].delete_many({"_id": {"$in": keys}}, session=session)
            self.db.revisions.insert_one(change, session=session)
            return revision

        return self._transaction(apply)
