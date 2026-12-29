"""Confirm only the frozen HDFS RF2 / ORC Snappy layout on the Phase 1 cluster."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
import json
from pathlib import Path
import tempfile
import time

import psutil
import pyarrow
from pyarrow import orc

from scripts.phase02_dataset import ROOT, DATA, REFERENCE, verify
from scripts.phase02_metrics import run_pair, digest, _Sampler
from scripts.phase1_codec import layout, overlaps, encode, decode
from scripts.phase1_fault import (EXPECTED, TOTAL, RETRIES, POLL, TIMEOUT, fetch, mapping,
                                  topology, snapshot, placement, removal, iso, write_json)
from scripts.phase1_hdfs import HDFS, ensure, wait_until
from scripts.phase1_storage import counters, selected, limits, summary

clock = time.perf_counter
LAYERS = {"bronze": ("compact", None), "stream": ("hour", 4), "batch": ("day", 72)}
DEST = ROOT / "docs/benchmark/phase_1_final"


@contextmanager
def resources(store, output):
    before = {**store.resources(), **counters()}
    sample = _Sampler(())
    sample.sample()
    sample.cpu = 0
    sample.worker.start()
    start = clock()
    try:
        yield
    finally:
        elapsed = clock()-start
        sample.stop.set()
        sample.worker.join()
        sample.sample()
        after = {**store.resources(), **counters()}
        output["resources"] = {k: after[k]-before[k] for k in before if k!="cluster_memory"}
        output["resources"].update(cluster_memory_start=before["cluster_memory"],
            cluster_memory_end=after["cluster_memory"],client_cpu_s=sample.cpu,
            client_peak_rss=sample.peak,sampling_errors=sample.missed,elapsed_s=elapsed)


def batch_write(store, data, directory, rows, mode):
    for stem, group in layout(rows, mode):
        key = f"{directory}/{stem}.orc"
        payload = encode(group,"orc")
        store.write(key,payload)
        data[key] = payload


def write(store, layer, mode, history, news, meter, stats):
    files = {}
    for phase, rows in (("history",history),("append",news)):
        start = clock()
        latencies = []
        prior = len(files)
        step = len(rows) if phase=="history" else 300
        for offset in range(0,len(rows),step):
            subset = rows[offset:offset+step]
            then = clock()
            batch_write(store,files,f"{layer}/{phase}{offset:05d}",subset,mode)
            elapsed = clock()-then
            latencies.append(elapsed)
            if phase=="append" and layer=="bronze":
                meter.record(elapsed*1000,len(subset))
        elapsed = clock()-start
        nbytes = sum(len(b) for b in list(files.values())[prior:])
        stats[phase] = dict(seconds=elapsed,rows=len(rows),bytes=nbytes,files=len(files)-prior,
                            rows_s=len(rows)/elapsed,MB_s=nbytes/1e6/elapsed,groups_s=latencies)
    return files


def scan(store, nodes, files, hours=None, workers=1):
    start = clock()
    active = {k:v for k,v in files.items() if not hours or overlaps(k,*limits(hours))}
    def get(name):
        return fetch(store.base,name,nodes,active[name],RETRIES)

    if workers==1:
        results = [get(name) for name in active]
    else:
        with ThreadPoolExecutor(workers) as pool:
            results = list(pool.map(get,active))
    transfers = clock()-start
    attempts = {name:item[0] for name,item in zip(active,results)}
    blobs = [blob for _,blob in results if blob is not None]
    rows = [r for blob in blobs for r in decode(blob,"orc")]
    if hours:
        rows = selected(rows,*limits(hours))
    elapsed = clock()-start
    nbytes = sum(map(len,blobs))
    result = dict(seconds=elapsed,transfer_s=transfers,files=len(active),bytes=nbytes,
                  rows=len(rows),rows_s=len(rows)/elapsed,MB_s=nbytes/1e6/elapsed,
                  files_read=len(blobs),first_pct=100*sum(v[0]["ok"] for v in attempts.values())/len(active),
                  final_pct=100*len(blobs)/len(active),retries=sum(len(v)-1 for v in attempts.values()),
                  attempts=attempts,sha256=digest(rows)["sha256"])
    return rows,result


def check(result, expected):
    if (result["files_read"]!=result["files"] or result["rows"]!=expected["rows"]
            or result["sha256"]!=expected["sha256"]):
        raise ValueError("incomplete or corrupt read")


def capacity(store, directory, files):
    actual = store.request("GETCONTENTSUMMARY",directory).json()["ContentSummary"]
    if (actual["fileCount"]!=len(files) or actual["length"]!=sum(map(len,files.values()))
            or actual["spaceConsumed"]!=2*actual["length"]):
        raise ValueError("RF2 space accounting mismatch")
    return dict(logical_bytes=actual["length"],physical_bytes=actual["spaceConsumed"],files=len(files))


def compact(store, nodes, files, expected, report):
    """Rewrite the settled Bronze batches to a fresh directory before retiring inputs."""
    target = {}
    report["before"] = capacity(store,"bronze",files)
    with resources(store,report):
        start = clock()
        rows,read = scan(store,nodes,files)
        report["source"] = read
        check(read,expected)
        t = clock()
        batch_write(store,target,"daily",rows,"day")
        report["write_s"] = clock()-t
        report["rewrite_s"] = clock()-start
        _,verify_output = scan(store,nodes,target)
        report["validation"] = verify_output
        check(verify_output,expected)
        if not store.request("DELETE","bronze",method="DELETE",recursive="true").json()["boolean"]:
            raise RuntimeError("failed to retire temporary inputs")
        report.update(seconds=clock()-start,before_files=len(files),after_files=len(target),
                      read_bytes=read["bytes"],write_bytes=sum(map(len,target.values())),
                      validation_bytes=verify_output["bytes"])
    return target


def layers(env, meter):
    store, nodes = env["store"],env["nodes"]
    history,news = env["data"]
    all_rows = history+news
    expected = digest(all_rows)
    for name,(mode,hours) in LAYERS.items():
        stats = env["record"]["layers"][name] = {}
        with resources(store,stats):
            files = write(store,name,mode,history,news,meter,stats)
            folder = name
            if name=="bronze":
                stats["compaction"] = {}
                files = compact(store,nodes,files,expected,stats["compaction"])
                folder = "daily"
            t = clock()
            names = store.files(folder)
            stats["list_s"] = clock()-t
            if names!=sorted(files):
                raise ValueError("listing mismatch")
            files = {k:files[k] for k in names}
            stats.update(capacity(store,folder,files))
            records,stats["full"] = scan(store,nodes,files)
            check(stats["full"],expected)
            if name=="bronze":
                env["actual"] = records
            if hours:
                stats["hours"] = hours
                window_expected = digest(selected(all_rows,*limits(hours)))
                stats["expected_window"] = window_expected
                _,stats["window"] = scan(store,nodes,files,hours)
                check(stats["window"],window_expected)
            t = clock()
            keys = {r["article_key"] for r in all_rows[:10]}
            lookup = lambda items: sorted(r["id"] for r in items if r["article_key"] in keys)
            groups, found = summary(records),lookup(records)
            stats["query_s"] = clock()-t
            if groups!=summary(all_rows) or found!=lookup(all_rows):
                raise ValueError("query mismatch")
            t = clock()
            for key in files:
                logs,head = fetch(store.base,key,nodes,files[key],RETRIES,probe=True)
                if head is None:
                    raise ValueError(logs)
            stats["open_s"] = clock()-t
            env["files"][name] = files
        print(env["record"]["run"],name,stats["files"],stats["full"]["rows"],flush=True)


def fault(env):
    store,nodes = env["store"],env["nodes"]
    report = env["record"]["fault"]
    target = store.docker.containers.get("a2phase1-nn-1")
    names = [k for group in env["files"].values() for k in group]
    pre = report["pre"] = snapshot(store,names,"preflight")
    if topology()!=set(nodes) or placement(pre,set(nodes),2)["under_replicated"]:
        raise RuntimeError("not fully replicated")
    largest = max(env["files"]["bronze"],key=lambda k:len(env["files"]["bronze"][k]))
    addr = sorted(pre["blocks"][largest]["locations"])[0]
    victim = next(c for c in store.dns if c.name==nodes[addr]["node"])
    report.update(victim=victim.name,victim_addr=addr,largest_file=largest,initial_nodes=nodes)

    def read_all(active):
        def one(item):
            name,files = item
            t = clock()
            _,result = scan(store,active,files,workers=12)
            result["intact"] = result["rows"]==TOTAL and result["sha256"]==EXPECTED
            result["elapsed_verified_s"] = clock()-t
            return name,result
        with ThreadPoolExecutor(3) as pool:
            return dict(pool.map(one,env["files"].items()))

    def detect(since):
        deadline = clock()+90
        while clock()<deadline:
            event = removal(target,since-1,addr)
            if event and topology()==set(nodes)-{addr}:
                return event
            time.sleep(POLL)
        raise TimeoutError("missing NameNode death confirmation")

    try:
        victim.stop(timeout=8)
        since = time.time()
        report["stop_return"] = iso(since)
        with ThreadPoolExecutor(1) as pool:
            detected = pool.submit(detect,since)
            report["immediate"] = read_all(nodes)
            event = detected.result()
        victim.reload()
        finished = report["finished"] = victim.attrs["State"]["FinishedAt"]
        report["death_log"] = event["log"]
        report["detection_s"] = event["epoch"]-datetime.fromisoformat(finished[:26]+"+00:00").timestamp()
        report["confirmed"] = read_all(nodes)
        down = report["down"] = snapshot(store,names,"confirmed")
        report["down_status"] = placement(down,set(nodes)-{addr},2)
    finally:
        start = clock()
        report["restart"] = iso(time.time())
        victim.start()
        wait_until(lambda: len(topology())==3)
        report["registration_s"] = clock()-start
        store.map_ports()
    current = mapping(store)
    def replicas():
        snap = snapshot(store,names,"after")
        counts = placement(snap,set(current),2)
        report["after"] = snap
        return not counts["under_replicated"] and counts["replicas"]==2*len(names)
    with ThreadPoolExecutor(1) as pool:
        def wait_replicas():
            wait_until(replicas)
            return clock()-start
        restored = pool.submit(wait_replicas)
        report["recovered"] = read_all(current)
        report["recovery_s"] = clock()-start
        report["replication_s"] = restored.result()
    if not all(v["intact"] for v in report["recovered"].values()):
        raise RuntimeError("recovery hash mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder",type=Path,default=DEST)
    folder = parser.parse_args().folder
    folder.mkdir(parents=True,exist_ok=True)
    if any((folder/f).exists() for f in ("pair.json","run1.json","run2.json")):
        raise FileExistsError("use a fresh output directory")
    verify(DATA)
    def load(name):
        with (DATA/(name+".jsonl")).open(encoding="utf8") as f:
            return [json.loads(line) for line in f]
    past,news = load("history"),load("normal")
    if (len(past),len(news))!=(13940,3211) or digest(past+news)["sha256"]!=EXPECTED:
        raise ValueError("wrong reference")
    if orc.ORCFile(pyarrow.BufferReader(encode(past[:1],"orc"))).compression!="SNAPPY":
        raise ValueError("unexpected codec")
    start = clock()
    ensure(3)
    service_s = clock()-start

    def init(i):
        store = HDFS(3,2)
        return dict(store=store,nodes=mapping(store),temp=tempfile.TemporaryDirectory(),files={},
                    record=dict(run=i,utc=iso(time.time()),layers={},fault={},service_s=service_s,
                                codec="ORC Snappy",pyarrow=pyarrow.__version__,psutil=psutil.__version__,
                                rf=2,datanodes=3,timeout=TIMEOUT,retries=RETRIES))

    def prepare(env):
        env["data"] = past,news
        return past

    def outputs(env):
        fault(env)
        return env["actual"]

    def cleanup(env):
        write_json(folder/f"run{env['record']['run']}.json",env["record"])
        env["temp"].cleanup()
        env["store"].close()

    result = run_pair(technology="HDFS-3-RF2-ORC-Snappy",scenario="storage",
                      manifest=REFERENCE/"manifest.json",config=REFERENCE/"config.json",
                      expected=len(news),initialize=init,prepare=prepare,process=layers,
                      outputs=outputs,storage=lambda e:e["temp"].name,
                      cleanup=cleanup,report=folder/"pair.json")
    for run in result["runs"]:
        path = folder/f"run{run['run']}.json"
        record = json.loads(path.read_bytes()) if path.exists() else {}
        record.update(run)
        write_json(path,record)
        print(run["status"],run.get("error",""),flush=True)
    if not result["valid"]:
        raise RuntimeError("inspect pair.json")


if __name__=="__main__":
    main()
