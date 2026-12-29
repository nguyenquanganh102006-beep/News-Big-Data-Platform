"""One ordered writer per group. Acknowledgement follows HDFS and DuckDB."""
import json
import multiprocessing
import os
import sys
import threading
import time
import traceback
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from phase3.pipeline import Sink, prepare


def consumer(topic, group, workers, handle, ready):
    from kafka import KafkaConsumer
    from kafka.structs import OffsetAndMetadata
    client = KafkaConsumer(topic, bootstrap_servers="kafka:9092", group_id=group,
                           auto_offset_reset="earliest", enable_auto_commit=False,
                           max_poll_interval_ms=600000)
    pool = ProcessPoolExecutor(workers, mp_context=multiprocessing.get_context("spawn")) if workers else None
    announced = False
    while True:
        batch = client.poll(timeout_ms=100, max_records=8 if pool else 1)
        if client.assignment() and not announced:
            ready()
            announced = True
        for tp, rows in batch.items():
            values = [r.value for r in rows]
            for row, payload in zip(rows, pool.map(prepare,values) if pool else values):
                handle(row.offset,payload)
                client.commit({tp:OffsetAndMetadata(row.offset+1,"",-1)})


def run(root, engine, tuning):
    lock = threading.Lock()
    current = None
    sink = None
    spec = None

    def control():
        nonlocal current, sink, spec
        while True:
            time.sleep(.02)
            if not (root/"command").exists():
                continue
            with lock:
                try:
                    msg = (root/"command").read_text()
                    (root/"command").unlink()
                    if msg == "audit":
                        report = sink.audit()
                        sink.close()
                        (current/"audit").write_text(json.dumps(report))
                        current = None
                    else:
                        current = root/msg
                        spec = json.loads((current/"plan").read_text())
                        sink = Sink(current,spec["history_n"])
                        (current/"loaded").touch()
                except BaseException:
                    traceback.print_exc()
                    os._exit(2)

    def handle(offset, payload):
        obj = json.loads(payload)
        directory = root/obj["benchmark_run_id"]
        if (directory/"audit").exists():
            return
        while current != directory or not (directory/"loaded").exists():
            time.sleep(.02)
        if "row" not in obj:
            obj = json.loads(prepare(payload))
        with lock:
            seq = obj["sequence_number"]
            def hook(point):
                if (seq == len(spec["indices"])//2 and spec["scenario"] in ("F1-"+point,"F2-"+point)
                        and not (directory/"fault").exists()):
                    (directory/"fault").write_text(str(time.time()))
                    while True:
                        time.sleep(.05)

            m = sink.accept(obj,hook)
            end = time.time()
            m.update(seq=seq, offset=offset, end=end, latency=(end-obj["producer_send_time"])*1000,
                     queue=(obj["start"]-obj["producer_send_time"])*1000,
                     processing=(end-obj["start"])*1000, preprocess=obj["preprocess"], feature=obj["feature"])
            with (directory/"records").open("a") as f:
                print(json.dumps(m),file=f)

    threading.Thread(target=control,daemon=True).start()
    def ready():
        (root/"ready").touch()
    topic = root.name
    group = topic+"-group"
    if engine in ("S0","S1"):
        consumer(topic,group,0 if engine=="S0" else int(float(tuning)),handle,ready)
    else:
        from importlib import import_module
        module = import_module("phase3.engines."+dict(S2="quix",S3="spark",S4="flink")[engine])
        module.run(topic,group,str(root/"checkpoint"),float(tuning),handle,ready)


if __name__ == "__main__":
    run(Path(sys.argv[1]),*sys.argv[2:])
