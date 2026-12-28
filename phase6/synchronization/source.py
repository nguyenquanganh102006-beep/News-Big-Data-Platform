"""Private benchmark Gold staging on Mongo. Immutable chunks and atomic generation pointer."""
from hashlib import sha256
from io import BytesIO
from datetime import datetime,timezone
from time import perf_counter
import polars as pl

GOLD=("events","articles","links","reviews")


def now():
    return datetime.now(timezone.utc).isoformat()


class Source:
    """No production URI or credentials accepted. Only the isolated Compose network."""
    def __init__(self):
        from pymongo import MongoClient
        self.client=MongoClient("mongodb://mongo:27017",serverSelectionTimeoutMS=12000)
        self.db=self.client.phase6_source
        self.current=None
        self.cache={}

    def commit(self, frames, full=False):
        start=perf_counter()
        parts={}
        written=0
        for name in GOLD:
            if not full and self.current and self.current[name] is frames[name]:
                parts[name]=self.parts[name]
                continue
            buf=BytesIO()
            frames[name].write_ipc(buf,compression="lz4")
            payload=buf.getvalue()
            parts[name]=[]
            for i in range(0,len(payload),4*1024**2):
                chunk=payload[i:i+4*1024**2]
                key=sha256(chunk).hexdigest()
                parts[name].append(key)
                if full:
                    self.db.chunks.replace_one({"_id":key},{"_id":key,"data":chunk},upsert=True)
                    written+=len(chunk)
                else:
                    record=self.db.chunks.update_one({"_id":key},{"$setOnInsert":{"data":chunk}},upsert=True)
                    if record.upserted_id:
                        written+=len(chunk)
        self.parts=parts
        self.db.state.replace_one({"_id":"head"},{"_id":"head","parts":parts},upsert=True)
        mark=now()
        self.current=frames
        return dict(commit=mark,gold_write_ms=(perf_counter()-start)*1000,new_chunk_bytes=written)

    def read(self,incremental=False):
        parts=self.db.state.find_one({"_id":"head"})["parts"]
        result=dict(self.current)
        cached={}
        self.transfer_bytes=0
        for name,keys in parts.items():
            buf=BytesIO()
            for key in keys:
                data=self.cache.get(key) if incremental else None
                if data is None:
                    data=self.db.chunks.find_one({"_id":key})["data"]
                    self.transfer_bytes+=len(data)
                cached[key]=data
                if sha256(data).hexdigest()!=key:
                    raise ValueError("Corrupted analytical export")
                buf.write(data)
            buf.seek(0)
            result[name]=pl.read_ipc(buf)
        self.cache=cached
        return result

    def reset(self):
        # Only the private, per-repetition database in the isolated Compose project.
        self.db.chunks.delete_many({})
        self.db.state.delete_many({})
        self.cache={}
        self.current=None

    def usage(self):
        return {k:v for k,v in self.db.command("dbStats").items()
                if k in ("dataSize","storageSize","indexSize")}

    def close(self):
        self.client.close()
