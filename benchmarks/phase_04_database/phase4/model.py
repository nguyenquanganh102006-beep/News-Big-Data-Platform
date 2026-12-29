"""Logical persistence boundary. Time values in secondary indexes are UTC microseconds."""
from collections import Counter
from datetime import datetime, timezone, timedelta
from hashlib import sha256
import json
from time import perf_counter
from typing import Protocol

EPOCH = datetime(1970,1,1,tzinfo=timezone.utc)
TABLES = ("events","articles","revisions")


def micros(stamp):
    if isinstance(stamp,str):
        stamp = datetime.fromisoformat(stamp.replace("Z","+00:00"))
    return (stamp-EPOCH)//timedelta(microseconds=1)


def encode(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,
                      allow_nan=False,default=lambda v:v.astimezone(timezone.utc).isoformat())


def digest(value):
    return sha256(encode(value).encode()).hexdigest()


def empty():
    return {table:{} for table in TABLES}


def diff(before,after):
    return {t:{k:after[t].get(k) for k in sorted(before[t].keys()|after[t].keys())
               if before[t].get(k)!=after[t].get(k)} for t in TABLES}


def apply(state,delta):
    for t,changes in delta.items():
        for k,v in changes.items():
            if v is None:
                state[t].pop(k,None)
            else:
                state[t][k] = v


def validate(state):
    counts = Counter()
    for key,row in state["articles"].items():
        event = row["event"]
        if bool(event)==bool(row["review"]) or key!=row["article_key"]:
            raise ValueError("invalid assignment")
        if event:
            if event not in state["events"] or row["link"]["event_id"]!=event:
                raise ValueError("dangling membership")
            counts[event]+=1
    for key,row in state["events"].items():
        if counts[key]!=row["article_count"] or state["articles"][row["anchor_article_key"]]["event"]!=key:
            raise ValueError("invalid anchor or aggregation")
    return digest(state)


class GoldDatabaseAdapter(Protocol):
    def initialize(self): ...
    def write(self,delta,*,interrupt=False): ...
    def catalog(self,province,low,high): ...
    def members(self,event_ids,low,high): ...
    def article_fingerprint(self,key): ...
    def details(self,event_id): ...
    def summary(self,low,high): ...
    def export(self): ...
    def size(self): ...
    def close(self): ...


def open_adapter(engine,name):
    if engine not in ("duckdb","postgres","mongodb"):
        raise ValueError(engine)
    if engine=="mongodb":
        from .mongo import Mongo
        return Mongo(name)
    from .sql import SQL
    return SQL(engine,name)


def candidates(db,article,hours):
    from events.location import compatible_location
    from events.retrieval import retrieve_candidates
    import polars as pl
    stamp = micros(article["published_at"])
    low = stamp-hours*3600000000
    begin = perf_counter()
    events = db.catalog(article["province"],low,stamp)
    member_rows = db.members([r["event_id"] for r in events],low,stamp) if events else []
    fetched = perf_counter()
    from events.adapter import prepare_article
    grouped = {e["event_id"]:{} for e in events}
    for row in member_rows:
        payload = json.loads(row["extraction_payload"])
        grouped[row["event"]][row["article_key"]] = prepare_article(payload,row["article_key"])
    catalog = [{"event_id":e["event_id"],"province":e["province"],
                "anchor_published_at":datetime.fromisoformat(e["anchor_published_at"])} for e in events]
    materialized = perf_counter()
    if catalog and article["province"]:
        catalog = retrieve_candidates(article,pl.DataFrame(catalog),radius_hours=hours).candidates.to_dicts()
    anchors = {e["event_id"]:e["anchor_article_key"] for e in events}
    result = []
    for e in catalog:
        eid = e["event_id"]
        members = grouped[eid]
        key = anchors[eid]
        if compatible_location(article,members[key]):
            result.append((eid,key,sorted(members),sorted({v for m in members.values() for v in m["vehicles"]})))
    end = perf_counter()
    return result,dict(query_ms=1000*(fetched-begin),materialize_ms=1000*(materialized-fetched),
                       prepare_ms=1000*(end-materialized),candidates_avg=len(result))
