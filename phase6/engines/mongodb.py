import os

from .base import Engine, portable, restore


class MongoDB(Engine):
    def initialize(self):
        from pymongo import MongoClient
        self.client=MongoClient(os.environ.get("PHASE6_MONGO_URI","mongodb://mongo:27017"),
                                serverSelectionTimeoutMS=10000,maxPoolSize=16)
        self.version=self.client.server_info()["version"]

    def _load(self,snap,frames):
        from pymongo.write_concern import WriteConcern
        db=self.client.get_database(snap.key,write_concern=WriteConcern(w="majority",j=True))
        for name,frame in frames.items():
            collection=db.create_collection(name)
            for batch in frame.iter_slices(1024):
                collection.insert_many(portable(batch).to_dicts(),ordered=True)
            if name=="events":
                collection.create_index("event_id",unique=True)
                collection.create_index([("country",1),("country_method",1)])
                collection.create_index("first_published_at")
            if name in ("articles","links"):
                collection.create_index("article_key",unique=True)
            if name=="links":
                collection.create_index([("event_id",1),("p_source",1)])

    def _read(self,snap,name):
        schema=snap.schemas[name]
        cursor=self.client[snap.key][name].find({},dict.fromkeys(schema,1)|{"_id":0})
        chunks=[]
        buffer=[]
        for doc in cursor:
            buffer.append(tuple(doc.get(k) for k in schema))
            if len(buffer)==8192:
                chunks.append(restore(buffer,schema))
                buffer=[]
        if buffer or not chunks:
            chunks.append(restore(buffer,schema))
        import polars as pl
        return pl.concat(chunks)

    def _group(self,snap,name,keys,predicate):
        pipeline=[]
        if predicate:
            key,value=predicate
            pipeline.append({"$match":{"$expr":{"$gte":[{"$indexOfCP":["$"+key,{"$literal":value}]},0]}}})
        pipeline.append({"$group":{"_id":{k:"$"+k for k in keys} or None,"n":{"$sum":1}}})
        self._thread.last=name,pipeline
        docs=self.client[snap.key][name].aggregate(pipeline,allowDiskUse=True)
        return [tuple(d["_id"].get(k) for k in keys)+(d["n"],) for d in docs] or ([] if keys else [(0,)])

    def explain(self,qid=None):
        name,pipeline=self._thread.last
        with self.pin() as snap:
            return self.client[snap.key].command("explain",{"aggregate":name,"pipeline":pipeline,"cursor":{}})

    def measure_resources(self):
        with self.pin() as snap:
            stats=self.client[snap.key].command("dbStats")
            return dict(snapshot_bytes=stats["storageSize"],index_bytes=stats["indexSize"])

    def _remove(self,snap):
        self.client.drop_database(snap.key)

    def _close(self):
        self.client.close()
