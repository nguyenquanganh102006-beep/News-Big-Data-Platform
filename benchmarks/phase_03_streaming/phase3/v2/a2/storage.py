"""Replayable intake, native A2 journal, parallel immutable Silver and causal Gold."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from hashlib import sha256
import json
import pickle
import shutil
import sqlite3
import threading
from time import time, perf_counter
from types import SimpleNamespace
from unittest.mock import patch

import polars as pl
from a2 import state, gold
from a2.windows import checkpoint
from scripts.phase2_storage import Store, silver_bytes, silver_frame
from .history import ROOT
from .oracle import audit


class Inbox:
    def __init__(self, root):
        self.lock = threading.Lock()
        self.topic = root.name
        self.db = sqlite3.connect(root/"inbox.db",check_same_thread=False)
        self.db.executescript("""PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS pending(seq INTEGER PRIMARY KEY,p INTEGER,o INTEGER,body BLOB,UNIQUE(p,o));""")

    def submit(self,items):
        with self.lock,self.db:
            for p,o,body in items:
                envelope = json.loads(body)
                if envelope["benchmark_run_id"] != self.topic:
                    raise ValueError("foreign message")
                seq = envelope["sequence_number"]
                cur = self.db.execute("INSERT OR IGNORE INTO pending VALUES(?,?,?,?)",(seq,p,o,body))
                if not cur.rowcount and self.db.execute("SELECT p,o,body FROM pending WHERE seq=?",(seq,)).fetchone()!=(p,o,body):
                    raise ValueError("conflicting replay")

    def take(self,seq,limit):
        with self.lock:
            rows = self.db.execute("SELECT * FROM pending WHERE seq>=? ORDER BY seq LIMIT ?",(seq,limit)).fetchall()
        result = []
        for s,p,o,body in rows:
            if s!=seq+len(result):
                break
            result.append(SimpleNamespace(topic=self.topic,partition=p,offset=o,value=body))
        return result


def timed(obj, field, target, key):
    fn = getattr(obj,field)
    def call(*args,**kwargs):
        t = perf_counter()
        result = fn(*args,**kwargs)
        target[key] += (perf_counter()-t)*1000
        if key=="retrieve":
            target["candidates"] += len(result)
        return result
    return patch.object(obj,field,call)


class Owner:
    def __init__(self,path,n,writers):
        self.path = path
        self.stream = path/"stream.duckdb"
        for file in ("state.duckdb","stream.duckdb"):
            if not (path/file).exists():
                shutil.copyfile(ROOT/str(n)/file,path/file)
        self.state = state.State(path/"state.duckdb")
        self.db = self.state.db
        self.db.execute("""CREATE TABLE IF NOT EXISTS progress(seq BIGINT PRIMARY KEY,metrics VARCHAR);
            CREATE TABLE IF NOT EXISTS receipts(id VARCHAR PRIMARY KEY,name VARCHAR,checksum BLOB,types BLOB)""")
        self.repo = gold.ProvisionalRepository(self.stream)
        self.store = Store("a2")
        self.store.base = "/phase3-a2/"+path.name
        self.local = threading.local()
        self.pool = ThreadPoolExecutor(writers) if writers>1 else None

    def client(self):
        if not self.pool:
            return self.store
        if not hasattr(self.local,"client"):
            self.local.client = Store("a2")
            self.local.client.base = self.store.base
        return self.local.client

    def write(self,row):
        start = perf_counter()
        k = row["article_key"]
        name = row["published_at"].strftime("silver/stream/day=%Y-%m-%d/hour=%H/")+k+"-"+row["input_fingerprint"]+".orc"
        frame = pl.DataFrame([row])
        frame = frame.with_columns([pl.col(c).cast(pl.List(pl.String)) for c,t in frame.schema.items() if t==pl.List(pl.Null)])
        blob = silver_bytes(frame)
        self.client()._transfer(name,blob)
        return (k,name,sha256(blob).digest(),pickle.dumps(frame.schema)),1000*(perf_counter()-start)

    def read(self,receipt):
        k,name,digest,types = receipt
        client = self.client()
        client.hashes[name] = digest
        row = silver_frame(client._transfer(name),pickle.loads(types)).row(0,named=True)
        if row["article_key"]!=k:
            raise ValueError("receipt mismatch")
        return row

    def match(self,row,m):
        if row["accident_label"]!="accident" and m["status"]!="updated":
            return
        begin = perf_counter()
        counters = Counter()
        db = self.repo.connection
        stamp = row["published_at"]
        m["active_l2"] = db.execute("SELECT count(*) FROM accident_events WHERE anchor_published_at BETWEEN ? AND ?",
                                   [stamp-timedelta(hours=4),stamp]).fetchone()[0]
        with timed(gold.ProvisionalRepository,"find_candidates",counters,"retrieve"), \
             timed(gold.MatchingService,"decide",counters,"score"),timed(gold,"text_model",counters,"score"):
            if m["status"]=="updated" or m["journal_replay"]:
                self.repo.close()
                gold.apply_gold(self.stream,pl.DataFrame([row]),4,{},provisional=True)
                self.repo = gold.ProvisionalRepository(self.stream)
            else:
                article = gold.prepare_article(row,row["article_key"])
                db.execute("BEGIN")
                gold.match(self.repo,[article],4,{}, {})
                db.execute("COMMIT")
        m.update(counters)
        m["gold"] = 1000*(perf_counter()-begin)-counters["retrieve"]-counters["score"]

    def batch(self,items,hook,process):
        # Never collapse two revisions of the same identity into one physical batch.
        seen = set()
        for i,item in enumerate(items):
            key = json.loads(item.value)["message_id"]
            if key in seen:
                return self.batch(items[:i],hook,process)+self.batch(items[i:],hook,process)
            seen.add(key)
        begin = time()
        stages = Counter()
        with timed(state,"normalize_article",stages,"normalize"), timed(state,"clean_article",stages,"normalize"), \
             timed(state,"signature",stages,"identity"):
            counts = self.state.ingest(items)
        group,changed = [],[]
        for item in items:
            obj = json.loads(item.value)
            key,status,fp = self.db.execute("""SELECT article_key,status,message_fingerprint FROM kafka_messages
                WHERE topic=? AND partition_id=? AND offset_id=?""",[item.topic,item.partition,item.offset]).fetchone()
            if key!=obj["message_id"] or fp!=sha256(item.value).hexdigest():
                raise ValueError("identity mismatch")
            m = dict(seq=obj["sequence_number"],sent=obj["producer_send_time"],start=begin,status=status,
                     partition=item.partition,offset=item.offset,journal_replay=bool(counts["replayed"]))
            group.append(m)
            if status in ("inserted","updated"):
                payload,digest = self.db.execute("SELECT payload,fingerprint FROM raw_articles WHERE article_key=?",[key]).fetchone()
                changed.append(dict(json.loads(payload),input_fingerprint=digest))
        stages["journal"] = 1000*(time()-begin)-sum(stages.values())
        results = iter(process(changed))
        tasks = []
        for m in group:
            m.update({k:v/len(items) for k,v in stages.items()})
            hook("before",m["seq"])
            if m["status"] in ("inserted","updated"):
                result = next(results)
                row = result["row"]
                m.update(result["stages"],label=row["accident_label"],duplicate=row["is_duplicate"],
                         duplicate_status=row["duplicate_status"])
                tasks.append((m,row,self.pool.submit(self.write,row) if self.pool else self.write(row)))
        receipts = []
        for m,row,task in tasks:
            receipt,m["silver"] = task.result() if self.pool else task
            receipts.append(receipt)
            self.match(row,m)
        start = time()
        self.db.execute("BEGIN")
        if receipts:
            self.db.executemany("INSERT OR REPLACE INTO receipts VALUES(?,?,?,?)",receipts)
            checkpoint(self.db,"stream",pl.DataFrame([r for _,r,_ in tasks],infer_schema_length=None))
        self.db.executemany("INSERT INTO progress VALUES(?,?)",[(m["seq"],json.dumps(m)) for m in group])
        self.db.execute("COMMIT")
        end = time()
        for m in group:
            hook("after",m["seq"])
            m.update(end=end,commit=1000*(end-start)/len(group),latency=1000*(end-m["sent"]),
                     queue=1000*(begin-m["sent"]),processing=1000*(end-begin))
        return group

    def audit(self):
        receipts = self.db.execute("SELECT * FROM receipts ORDER BY id").fetchall()
        rows = list(self.pool.map(self.read,receipts) if self.pool else map(self.read,receipts))
        self.repo.close()
        self.state.close()
        self.repo = None
        result = audit(self.path,pl.DataFrame(rows,infer_schema_length=None))
        result["ids"] = [r[0] for r in receipts]
        return result

    def close(self):
        if self.pool:
            self.pool.shutdown()
        if self.repo:
            self.repo.close()
            self.state.close()
