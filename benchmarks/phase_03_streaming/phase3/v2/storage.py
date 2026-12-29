"""Coordinated causal mutations, independent HDFS writes and replay receipts."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import json
import sqlite3
import threading
import time

from phase3.pipeline import Sink, gold, prepare_article, pl, silver_bytes, Store
from phase3.v2.index import Index


class Inbox:
    """At-least-once input, independent of order across partitions."""
    def __init__(self, root):
        self.lock = threading.Lock()
        self.db = sqlite3.connect(root/"inbox.sqlite", check_same_thread=False)
        self.db.executescript("""PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
          CREATE TABLE IF NOT EXISTS pending(seq INTEGER PRIMARY KEY, id TEXT NOT NULL, body BLOB NOT NULL);""")

    def submit(self, items):
        rows = []
        for body in items:
            obj = json.loads(body)
            rows.append((obj["sequence_number"],obj["message_id"],body))
        with self.lock,self.db:
            self.db.executemany("INSERT OR IGNORE INTO pending VALUES(?,?,?)",rows)
            for seq,key,_ in rows:
                if self.db.execute("SELECT id FROM pending WHERE seq=?",(seq,)).fetchone()[0]!=key:
                    raise ValueError("conflicting replay")

    def take(self, seq, limit):
        with self.lock:
            rows = self.db.execute("SELECT seq,body FROM pending WHERE seq>=? ORDER BY seq LIMIT ?",
                                   (seq,limit)).fetchall()
        return [body for i,(s,body) in enumerate(rows) if s==seq+i]


class Owner(Sink):
    def __init__(self,directory,n,output_workers):
        super().__init__(directory,n)
        self.index = Index(self.history)
        self.local = threading.local()
        self.pool = ThreadPoolExecutor(output_workers) if output_workers>1 else None
        self.anchors = [t for t, in self.db.execute(
            "SELECT anchor_published_at FROM canonical_events").fetchall()]
        self.db.execute("CREATE TABLE IF NOT EXISTS progress(seq BIGINT PRIMARY KEY, metrics VARCHAR)")

    def write(self,row,name):
        begin = time.time()
        if not self.pool:
            client = self.store
        else:
            if not hasattr(self.local,"client"):
                self.local.client = Store("v2")
                self.local.client.base = self.store.base
            client = self.local.client
        frame = pl.DataFrame([row],infer_schema_length=None)
        blob = silver_bytes(frame.with_columns([
            pl.col(k).cast(pl.List(pl.String)) for k,t in frame.schema.items() if t==pl.List(pl.Null)]))
        client._transfer(name,blob)
        return client.hashes[name].hex(),(time.time()-begin)*1000

    def batch(self,objects,hook):
        start = time.time()
        group = []
        self.db.execute("BEGIN")
        known = set()
        for obj in objects:
            key,row = obj["message_id"],obj["row"]
            self.metrics = m = dict.fromkeys(("candidate","candidates","update","l1","l2","write"))
            m.update(seq=obj["sequence_number"],start=obj["start"],sent=obj["producer_send_time"],
                     feature=obj["feature"],preprocess=obj["preprocess"])
            group.append((key,row,m))
            if key in known or self.db.execute("SELECT 1 FROM receipts WHERE id=?", [key]).fetchone():
                m.update(replay=True)
                continue
            known.add(key)
            begin = time.time()
            entry,stats = self.index.tag(row,obj["blocking"])
            self.index.append(entry)
            m.update(stats,l1=(time.time()-begin)*1000)
            stamp = entry[0]
            m.update(active_l2=sum(stamp-timedelta(hours=4)<=t<=stamp for t in self.anchors),
                     duplicate=row["is_duplicate"],label=row["accident_label"])
            if not row["is_duplicate"] and row["accident_label"]=="accident":
                begin = time.time()
                gold.match(self.repo,[prepare_article(row,key)],4,{}, {})
                m["l2"] = (time.time()-begin)*1000-(m["update"] or 0)-(m["candidate"] or 0)
                if self.db.execute("SELECT 1 FROM canonical_events WHERE anchor_article_key=?",[key]).fetchone():
                    self.anchors.append(stamp)
            hook("before",m["seq"])
            name = stamp.strftime("silver/stream/day=%Y-%m-%d/hour=%H/")+key+".orc"
            m["path"] = name
            m["task"] = self.pool.submit(self.write,row,name) if self.pool else self.write(row,name)
        for key,row,m in group:
            if not m.get("replay"):
                job = m.pop("task")
                checksum,m["write"] = job.result() if self.pool else job
                self.db.execute("INSERT INTO receipts VALUES(?,?,?,?)",
                    [key,json.dumps(row,sort_keys=True),m.pop("path"),checksum])
            self.db.execute("INSERT INTO progress VALUES(?,?)",[m["seq"],json.dumps(m)])
        self.db.execute("COMMIT")
        end = time.time()
        for _,_,m in group:
            hook("after",m["seq"])
            m.update(end=end,latency=(end-m["sent"])*1000,queue=(m["start"]-m["sent"])*1000,
                     processing=(end-m["start"])*1000,group_ms=(end-start)*1000)
        return [m for _,_,m in group]

    def close(self):
        if self.pool:
            self.pool.shutdown()
        super().close()
