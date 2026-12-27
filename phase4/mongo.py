"""Event summaries plus referenced articles with embedded decision or review."""
import os
from pymongo import MongoClient, ReplaceOne, DeleteOne, ASCENDING
from pymongo.write_concern import WriteConcern
from pymongo.read_concern import ReadConcern
from .model import TABLES, micros


class Mongo:
    def __init__(self,name):
        if not name.startswith("p4_"):
            raise ValueError(name)
        self.client = MongoClient(os.environ["PHASE4_MONGO_URI"],maxPoolSize=16,serverSelectionTimeoutMS=10000)
        self.db = self.client.get_database(name,write_concern=WriteConcern(w="majority",j=True))
        self.version = self.client.server_info()["version"]
        if not self.client.admin.command("hello").get("setName"):
            raise RuntimeError("replica set required")

    def initialize(self):
        for table in TABLES:
            if table not in self.db.list_collection_names():
                self.db.create_collection(table)
        self.db.events.create_index("anchor_article_key",unique=True)
        self.db.events.create_index([("province",ASCENDING),("_ts",ASCENDING),("_id",ASCENDING)])
        self.db.events.create_index("_ts")
        self.db.articles.create_index([("event",ASCENDING),("_ts",ASCENDING),("_id",ASCENDING)])

    def reset(self):
        for t in TABLES:
            self.db[t].delete_many({})

    def write(self,delta,*,interrupt=False):
        with self.client.start_session() as s:
            with s.start_transaction(read_concern=ReadConcern("snapshot"),write_concern=WriteConcern(w="majority",j=True)):
                for t in TABLES:
                    ops = []
                    for k,v in delta[t].items():
                        if v is None:
                            ops.append(DeleteOne({"_id":k}))
                        else:
                            doc = dict(v,_id=k)
                            if t!="revisions":
                                doc["_ts"] = micros(v["anchor_published_at" if t=="events" else "published_at"])
                            ops.append(ReplaceOne({"_id":k},doc,upsert=True))
                    if ops:
                        self.db[t].bulk_write(ops,ordered=True,session=s)
                    if interrupt=="interrupted_batch" and t=="events":
                        os._exit(71)
                if interrupt:
                    os._exit(71)

    def catalog(self,province,low,high):
        query = {"_ts":{"$gte":low,"$lte":high}}
        if province is not ...:
            query["province"] = province
        return list(self.db.events.find(query,{"_ts":0,"_id":0}).sort([("_ts",1),("_id",1)]))

    def members(self,ids,low,high):
        return list(self.db.articles.find({"event":{"$in":ids},"_ts":{"$gte":low,"$lte":high}},
                                          {"_ts":0,"_id":0}).sort("_id"))

    def article_fingerprint(self,key):
        return self.db.articles.find_one({"_id":key},{"input_fingerprint":1})["input_fingerprint"]

    def details(self,eid):
        return list(self.db.events.find({"_id":eid},{"_id":0,"_ts":0}))

    def summary(self,low,high):
        return [(r["_id"],r["n"]) for r in self.db.events.aggregate([
            {"$match":{"_ts":{"$gte":low,"$lte":high}}},{"$group":{"_id":"$province","n":{"$sum":1}}}])]

    def export(self):
        return {t:{row.pop("_id"):row for row in self.db[t].find({},{"_ts":0})} for t in TABLES}

    def size(self):
        stats = [self.db.command("collStats",t) for t in TABLES]
        index = sum(r["totalIndexSize"] for r in stats)
        return sum(r["storageSize"] for r in stats)+index,index

    def explain(self,*args):
        return None

    def close(self):
        self.client.close()
