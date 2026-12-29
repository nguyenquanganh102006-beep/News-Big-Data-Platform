"""Native intake with bounded batching and a replayable sequence barrier."""
from concurrent.futures import ProcessPoolExecutor
from importlib import import_module
import json
import multiprocessing
import os
from pathlib import Path
import sys
import threading
import time
import traceback

from phase3.runner import save
from phase3.v2.a2.features import extract
from phase3.v2.a2.storage import Inbox, Owner


def run(root):
    config = json.loads((root/"config").read_bytes())
    engine = config["engine"]
    size = config["batch"]
    topic = root.name
    group = topic+"-group"
    pool = (ProcessPoolExecutor(config["workers"],mp_context=multiprocessing.get_context("spawn"))
            if engine in ("S1","S2","S4") else None)
    inbox = Inbox(root)
    ready_path = root/"ready"
    mark = root/"fault"
    end_warm = config["warm"]
    total = config["count"]+end_warm
    direct = engine=="S0"
    writer = None
    position = 0

    process = lambda rows: list(pool.map(extract,rows)) if pool else list(map(extract,rows))

    class WorkerFailure(Exception):
        pass

    def hook(point,seq):
        if config["fault"].split("-")[-1]==point and seq==end_warm+config["count"]//2 and not mark.exists():
            if config["fault"].startswith("F1-"):
                raise WorkerFailure
            save(mark,{"time":time.time(),"position":seq})
            while True:
                time.sleep(.05)

    def restore():
        nonlocal position,writer
        actual = (root/"warm_done").exists()
        folder = root/("main-"+topic if actual else "warm-"+topic)
        folder.mkdir(exist_ok=True)
        init = time.time()
        writer = Owner(folder,config["history"] if actual else 0,config["writers"])
        rows = writer.db.execute("SELECT seq,metrics FROM progress ORDER BY seq").fetchall()
        position = (end_warm if actual else 0)+len(rows)
        if actual:
            if rows:
                now = time.time()
                with (root/"records").open("a") as file:
                    for _,raw in rows:
                        m = json.loads(raw)
                        m.update(end=now,latency=(now-m["sent"])*1000,queue=(m["start"]-m["sent"])*1000,
                                 processing=(now-m["start"])*1000,recovered=True)
                        print(json.dumps(m),file=file)
            save(root/"loaded",dict(seconds=time.time()-init,position=position))

    def step(items):
        nonlocal position
        if not items:
            return
        try:
            results = writer.batch(items,hook,process)
        except WorkerFailure:
            # Abort the business worker while the intake and checkpoint stay live.
            failed = time.time()
            writer.close()
            restore()
            save(mark,{"time":failed,"restored":time.time(),"position":position})
            return
        if position>=end_warm:
            with (root/"records").open("a") as file:
                for m in results:
                    print(json.dumps(m),file=file)
        position += len(items)
        if position==end_warm:
            writer.close()
            (root/"warm_done").touch()
            restore()

    def audit():
        if not (root/"audit").exists() and (root/"request").exists():
            if config["fault"]=="F3":
                replay = inbox.take(end_warm,config["count"])
                if len(replay)!=config["count"] or writer.state.ingest(replay)["replayed"]!=len(replay):
                    raise RuntimeError("journal replay failed")
            result = writer.audit()
            writer.close()
            save(root/"audit",result)

    def coordinate():
        try:
            restore()
            while True:
                if position==total:
                    audit()
                    time.sleep(.025)
                    continue
                items = inbox.take(position,min(size,(end_warm if position<end_warm else total)-position))
                if not items:
                    time.sleep(.004)
                    continue
                step(items)
        except BaseException:
            traceback.print_exc()
            os._exit(2)

    def submit(items):
        inbox.submit(items)
        if direct:
            while position<total:
                group = inbox.take(position,min(size,(end_warm if position<end_warm else total)-position))
                if not group:
                    break
                step(group)

    def set_processor(fn):
        nonlocal process
        process = fn
        threading.Thread(target=coordinate,daemon=True).start()

    submit.set_processor = set_processor
    if direct:
        restore()
        submit([])
    elif engine!="S3":
        threading.Thread(target=coordinate,daemon=True).start()
    if engine in ("S0","S1"):
        from kafka import KafkaConsumer
        client = KafkaConsumer(topic,bootstrap_servers="kafka:9092",group_id=group,
                               auto_offset_reset="earliest",enable_auto_commit=False,
                               max_poll_interval_ms=1800000)
        while True:
            batch = client.poll(timeout_ms=40,max_records=size)
            if client.assignment() and not ready_path.exists():
                ready_path.touch()
            if batch:
                items = [(r.partition,r.offset,r.value) for rows in batch.values() for r in rows]
                submit(items)
                client.commit()
            if direct and position==total:
                audit()
    else:
        module = import_module("phase3.v2.a2.engines."+dict(S2="quix",S3="spark",S4="flink")[engine])
        module.run(topic,group,str(root/"checkpoint"),config,submit,ready_path.touch)


if __name__=="__main__":
    run(Path(sys.argv[1]))
