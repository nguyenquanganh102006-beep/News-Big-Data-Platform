from time import perf_counter
from .base import Engine, restore
from phase6.synchronization.source import provision, write


class MongoDB(Engine):
    direct = True

    def initialize(self):
        from pymongo import MongoClient
        self.client=MongoClient("mongodb://mongo:27017",
                                serverSelectionTimeoutMS=10000,maxPoolSize=16)
        self.version=self.client.server_info()["version"]

    def _load(self,snap,frames):
        from pymongo.write_concern import WriteConcern
        db=self.client.get_database(snap.key,write_concern=WriteConcern(w="majority",j=True))
        start = perf_counter()
        provision(db,{name:frames[name] for name in ("events","articles","links","reviews")})
        gold_ms = (perf_counter()-start)*1000
        start = perf_counter()
        provision(db,{name:frames[name] for name in ("catalog","extracted")})
        silver_ms = (perf_counter()-start)*1000
        start = perf_counter()
        db.events.create_index([("country",1),("province",1),("first_published_at",1)])
        db.events.create_index([("first_published_at",1),("country",1)])
        db.events.create_index([("country",1),("country_method",1)])
        db.events.create_index([("p_local",1),("country",1)])
        db.events.create_index("event_id",unique=True)
        db.articles.create_index([("p_member",1),("source",1),("language",1)])
        db.articles.create_index([("source",1),("language",1),("published_at",1)])
        db.articles.create_index("article_key",unique=True)
        db.links.create_index([("event_id",1),("p_source",1)])
        db.links.create_index("article_key",unique=True)
        self.setup = dict(gold_provision_ms=gold_ms,silver_load_ms=silver_ms,
                          index_build_ms=(perf_counter()-start)*1000)

    def _apply(self,snap,delta):
        from pymongo.write_concern import WriteConcern
        db = self.client.get_database(snap.key,write_concern=WriteConcern(w="majority",j=True))
        write(db,delta)
        return dict(affected_tables=len(set(delta.upserts)|set(delta.deletes)))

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
            return self.client[snap.key].command("explain",{"aggregate":name,"pipeline":pipeline,"cursor":{}},verbosity="executionStats")

    def measure_resources(self):
        with self.pin() as snap:
            stats=self.client[snap.key].command("dbStats")
            return dict(snapshot_bytes=stats["storageSize"],index_bytes=stats["indexSize"],
                        storage_bytes=stats["storageSize"]+stats["indexSize"])

    def _remove(self,snap):
        self.client.drop_database(snap.key)

    def _close(self):
        self.client.close()
