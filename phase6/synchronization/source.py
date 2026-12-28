"""Single-writer Phase 6 Gold trace, local to the private Compose network."""
from dataclasses import replace
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4

import polars as pl

from .changes import GOLD, ChangeSet, key


def now():
    return datetime.now(timezone.utc).isoformat()


def _docs(name, frame):
    from phase6.engines.base import portable
    for doc in portable(frame).iter_rows(named=True):
        yield dict(doc, _id=doc[key(name)])


def provision(db, frames):
    for name,frame in frames.items():
        collection = db.create_collection(name)
        for batch in frame.iter_slices(2048):
            collection.insert_many(list(_docs(name,batch)), ordered=True)


def write(db, delta):
    """Publish the revision marker last. A failed batch invalidates this cell."""
    from pymongo import DeleteOne, ReplaceOne
    for name in sorted(set(delta.upserts)|set(delta.deletes)):
        ops = [DeleteOne({"_id":k}) for k in delta.deletes.get(name,())]
        if name in delta.upserts:
            ops.extend(ReplaceOne({"_id":d["_id"]},d,upsert=True)
                       for d in _docs(name,delta.upserts[name]))
        if ops:
            db[name].bulk_write(ops,ordered=True)
    db.state.replace_one({"_id":"head"},{"_id":"head","revision":delta.revision},upsert=True)


class Source:
    """The two direct adapters serve the exact database being written."""
    def __init__(self, engine):
        self.engine = engine
        self.current = None
        self.revision = 0
        self.transfer_bytes = 0
        self.failed = False
        if not engine.direct:
            from pymongo import MongoClient
            from pymongo.write_concern import WriteConcern
            self.client = MongoClient("mongodb://mongo:27017", serverSelectionTimeoutMS=12000)
            self.db = self.client.get_database("p6_gold_"+uuid4().hex,
                                               write_concern=WriteConcern(w="majority",j=True))

    def commit(self, frames, full=False, action="update"):
        if self.failed or full != (self.current is None):
            raise RuntimeError("Reset before a new provisioning")
        start = perf_counter()
        delta = None if full else ChangeSet.between(self.current,frames,self.revision+1,action)
        diff_ms = (perf_counter()-start)*1000
        start = perf_counter()
        try:
            if self.engine.direct:
                if full:
                    self.engine.prepare_dataset(frames,"provisioning")
                    with self.engine._lock:
                        self.engine._current.watermark = stamp = now()
                else:
                    self.engine.apply_updates(delta.project(frames))
                    stamp = self.engine.get_watermark()
            else:
                if full:
                    provision(self.db,{n:frames[n] for n in GOLD})
                else:
                    write(self.db,delta)
                stamp = now()
        except Exception:
            self.failed = True
            raise
        commit_ms = (perf_counter()-start)*1000
        self.current = frames
        self.delta = replace(delta,commit=stamp) if delta else None
        self.revision = delta.revision if delta else 0
        setup = dict(getattr(self.engine, 'setup', {})) if full else {}
        return dict(**setup,commit=stamp,commit_ms=commit_ms,gold_write_ms=commit_ms,diff_ms=diff_ms,
                    revision=self.revision,
                    upserts=sum(f.height for f in delta.upserts.values()) if delta else sum(frames[n].height for n in GOLD),
                    tombstones=sum(map(len,delta.deletes.values())) if delta else 0,
                    direct=self.engine.direct,backlog=0 if self.engine.direct else 1)

    def _fetch(self,name,ids=None):
        from bson import BSON
        from phase6.engines.base import restore
        schema = self.current[name].schema
        chunks, rows = [], []
        for doc in self.db[name].find({} if ids is None else {"_id":{"$in":ids}}):
            self.transfer_bytes += len(BSON.encode(doc))
            rows.append(tuple(doc.get(k) for k in schema))
            if len(rows) == 2048:
                chunks.append(restore(rows,schema))
                rows = []
        if rows or not chunks:
            chunks.append(restore(rows,schema))
        return pl.concat(chunks)

    def read(self, incremental=False):
        self.transfer_bytes = 0
        if self.failed or self.current is None:
            raise RuntimeError("Unavailable Gold snapshot")
        if self.engine.direct:
            # Receipt only. No analytics mirror, serialization or extra Gold reads.
            return self.delta if incremental else self.current
        if incremental:
            if self.db.state.find_one({"_id":"head"})["revision"] != self.revision:
                raise ValueError("Uncommitted revision")
            return self.delta.project(self.current, self._fetch)
        return self.current | {name:self._fetch(name) for name in GOLD}

    def usage(self):
        if self.engine.direct:
            return {"shared_with_engine":True, "storage_bytes":0}
        stats = self.db.command("dbStats")
        return dict(dataSize=stats["dataSize"],storageSize=stats["storageSize"],
                    indexSize=stats["indexSize"],storage_bytes=stats["storageSize"]+stats["indexSize"])

    def close(self):
        if not self.engine.direct:
            self.client.drop_database(self.db.name)
            self.client.close()
