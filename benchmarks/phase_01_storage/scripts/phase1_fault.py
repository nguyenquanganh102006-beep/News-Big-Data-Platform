"""One-DataNode outage only. Use an isolated, disposable a2phase1 cluster."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from threading import Event, Thread
import time
from urllib.parse import urlsplit

import requests

from scripts.phase02_dataset import DATA, ROOT, REFERENCE, verify
from scripts.phase02_metrics import digest
from scripts.phase1_codec import encode, decode
from scripts.phase1_hdfs import HDFS, NN, ensure

ORDER = (1, 2, 3, 2, 3, 1)
POLL = 0.5
TIMEOUT = (1.5, 20)
RETRIES = 2
TOTAL = 17151
EXPECTED = "3dc89415d85a4ce1f44d1b20bcff077dfc9eeae5825550bc2b5846e19dea7971"
BASE = "base/part-00000.parquet"
clock = time.perf_counter


def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="microseconds")


def write_json(path, data):
    tmp = path.with_suffix(".partial")
    tmp.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n", encoding="utf8")
    tmp.replace(path)


def dataset():
    verify(DATA)
    def load(name):
        with (DATA / (name+".jsonl")).open(encoding="utf8") as f:
            return [json.loads(line) for line in f]
    history, news = load("history"), load("normal")
    if (len(history), len(news)) != (13940, 3211) or digest(history+news)["sha256"] != EXPECTED:
        raise ValueError("unexpected Phase 1 input")
    parts = {BASE: history}
    for i in range(0, len(news), 300):
        parts[f"inc{i:05d}/part-00000.parquet"] = news[i:i+300]
    return {name: encode(rows,"parquet") for name, rows in parts.items()}


def snapshot(store, names, phase):
    snap = dict(phase=phase, utc=iso(time.time()), blocks={})
    for name in names:
        info = store.request("GET_BLOCK_LOCATIONS", name).json()["LocatedBlocks"]
        blocks = info["locatedBlocks"]
        if len(blocks) != 1 or info["isUnderConstruction"] or blocks[0]["isCorrupt"]:
            raise ValueError("expected one finalized non-corrupt block per file")
        block = blocks[0]
        snap["blocks"][name] = dict(block_id=block["block"]["blockId"],
                                    locations=[d["name"] for d in block["locations"]])
    snap["finished"] = iso(time.time())
    return snap


def placement(snap, active, rf):
    counts = [len(set(b["locations"]) & active) for b in snap["blocks"].values()]
    return dict(block_count=len(counts), unavailable=counts.count(0),
                under_replicated=sum(n < rf for n in counts), replicas=sum(counts))


def topology():
    r = requests.get(NN+"/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo", timeout=TIMEOUT)
    r.raise_for_status()
    bean = r.json()["beans"][0]
    return {v["xferaddr"] for v in json.loads(bean["LiveNodes"]).values()
            if v["adminState"] == "In Service"}


def mapping(store):
    result = {}
    for c in store.dns:
        c.reload()
        if not c.name.startswith("a2phase1-dn-") or c.status != "running":
            raise RuntimeError("unexpected DataNode")
        ip = c.attrs["NetworkSettings"]["Networks"]["a2phase1_default"]["IPAddress"]
        result[ip+":9866"] = dict(host=c.attrs["Config"]["Hostname"], node=c.name,
                                  port=c.ports["9864/tcp"][0]["HostPort"])
    if len(result)!=3:
        raise RuntimeError("need three distinct DataNodes")
    return result


def attempt(base, name, nodes, excluded, expected, probe):
    params = {"op":"OPEN","user.name":"hadoop"}
    if excluded:
        params["excludeDatanodes"] = ",".join(sorted(excluded))
    if probe:
        params["length"] = 1
    start = clock()
    info = dict(start=iso(time.time()), excluded=sorted(excluded), ok=False,
                nn_http=None, dn_http=None, location=None, target=None)
    data = None
    try:
        with requests.Session() as client:
            client.trust_env = False
            r = client.get(NN+"/webhdfs/v1"+base+"/"+name, params=params,
                           allow_redirects=False,timeout=TIMEOUT)
            info.update(nn_http=r.status_code, location=r.headers.get("Location"))
            if r.status_code!=307:
                raise ValueError("NameNode did not redirect")
            dest = urlsplit(info["location"])
            addr = next((a for a,n in nodes.items() if dest.hostname in
                         (n["host"],a.split(":")[0],n["node"])),None)
            if not addr:
                raise ValueError("unknown DataNode")
            node = nodes[addr]
            info.update(target=addr, node=node["node"], local_port=node["port"])
            resp = client.get("http://127.0.0.1:"+node["port"]+dest.path+"?"+dest.query,
                              allow_redirects=False, timeout=TIMEOUT)
            info.update(dn_http=resp.status_code, size=len(resp.content))
            if resp.status_code!=200 or resp.content!=(expected[:1] if probe else expected):
                raise ValueError("DataNode status or content mismatch")
            data = resp.content
            info["ok"] = True
    except (requests.RequestException, ValueError) as e:
        info.update(error=type(e).__name__, detail=str(e)[:360])
    info.update(seconds=clock()-start, finish=iso(time.time()))
    return info, data


def fetch(base, name, nodes, payload, retries, probe=False):
    attempts, excluded = [], set()
    for i in range(retries+1):
        if i:
            time.sleep(0.1)
        record, data = attempt(base,name,nodes,excluded,payload,probe)
        attempts.append(record)
        if record["ok"]:
            break
        if record["target"]:
            excluded.add(record["target"])
    return attempts, data


def measure(pool, base, nodes, files, retries, probe=False, gate=None):
    if gate:
        gate.wait()
    start = clock()
    result = dict(start=iso(time.time()), requests={})
    futures = {n:pool.submit(fetch,base,n,nodes,b,retries,probe) for n,b in files.items()}
    values = {}
    for n,f in futures.items():
        attempts, data = f.result()
        result["requests"][n] = attempts
        if data is not None:
            values[n] = data
    result.update(read_s=clock()-start, finish=iso(time.time()), blocks_read=len(values),
                  unavailable=len(files)-len(values), ok=len(values)==len(files),
                  first_pct=100*sum(v[0]["ok"] for v in result["requests"].values())/len(files),
                  final_pct=100*len(values)/len(files),
                  retries=sum(len(v)-1 for v in result["requests"].values()))
    if not probe:
        rows = [r for blob in values.values() for r in decode(blob,"parquet")]
        logical = digest(rows)
        result.update(rows=len(rows),pct=100*len(rows)/TOTAL,sha256=logical["sha256"],
                      verified=logical["sha256"]==EXPECTED and len(rows)==TOTAL,
                      verification_end=iso(time.time()))
    return result


def removal(nn, since, addr):
    for line in nn.logs(since=int(since)-1, timestamps=True).decode(errors="replace").splitlines():
        if "removeDeadDatanode: lost heartbeat from "+addr+"," in line:
            timestamp = line.split()[0]
            when = datetime.fromisoformat(timestamp[:26]+"+00:00").timestamp()
            if when>=since:
                return dict(log=line, epoch=when)
    return None


def observe(pool, base, nodes, files, stop, log, errors):
    while not stop.is_set():
        then = clock()
        try:
            log.append(measure(pool,base,nodes,files,RETRIES,probe=True))
        except Exception as exc:
            errors.append(str(exc))
            return
        stop.wait(max(0,1-(clock()-then)))


def collect(m, label, state):
    for key in ("read_s","blocks_read","unavailable","first_pct","final_pct","retries",
                "rows","pct","verified"):
        m[label+"_"+key] = state[key]


def execute(store, files, out, path):
    rf = out["rf"]
    m, stages, snaps = out["metrics"],out["reads"],out["placements"]
    nn = store.docker.containers.get("a2phase1-nn-1")
    if nn.labels.get("com.docker.compose.project")!="a2phase1":
        raise RuntimeError("wrong isolated cluster")
    nodes = out["nodes"] = mapping(store)
    if topology()!=set(nodes):
        raise RuntimeError("expected three live DataNodes")
    for key,data in files.items():
        store.write(key,data)
    store.replication({k:len(v) for k,v in files.items()})
    with ThreadPoolExecutor(36) as pool, ThreadPoolExecutor(2) as arms:
        def read(label, retry=0, gate=None):
            stages[label] = measure(pool,store.base,nodes,files,retry,gate=gate)
            collect(m,label,stages[label])
            return stages[label]

        def check(phase, active):
            snap = snapshot(store,files,phase)
            snap.update(placement(snap,active,rf))
            snaps.append(snap)
            return snap

        if not read("before")["verified"]:
            raise RuntimeError("preflight SHA mismatch")
        pre = check("preflight",set(nodes))
        if (pre["under_replicated"] or pre["replicas"]!=rf*len(files) or
                len({b["block_id"] for b in pre["blocks"].values()})!=len(files)
                or topology()!=set(nodes)):
            raise RuntimeError("preflight invalid placement")
        selected = urlsplit(store.request_location(BASE)).hostname
        victim = next(c for c in store.dns if c.attrs["Config"]["Hostname"]==selected)
        addr = next(a for a,n in nodes.items() if n["node"]==victim.name)
        if addr not in pre["blocks"][BASE]["locations"]:
            raise RuntimeError("victim does not hold base")
        survivors = set(nodes)-{addr}
        out.update(victim=victim.name, victim_addr=addr, namespace=store.base,
                   policy=dict(connect_s=TIMEOUT[0],read_s=TIMEOUT[1],max_retries=RETRIES,
                               poll_s=POLL, probe_interval_s=1,backoff_s=0.1))
        predicted = placement(pre,survivors,rf)
        m.update(predicted_unavailable=predicted["unavailable"],
                 predicted_under_replicated=predicted["under_replicated"])
        write_json(path,out)
        gate, stop = Event(), Event()
        probes, errors = out["probes"],out["errors"]
        monitor = Thread(target=observe,args=(pool,store.base,nodes,files,stop,probes,errors))
        jobs = [arms.submit(read,"no_retry",0,gate),arms.submit(read,"retry",RETRIES,gate)]
        out["stop_request"] = iso(time.time())
        try:
            victim.stop(timeout=8)
            t0 = time.time()
            out["stop_return"] = iso(t0)
            gate.set()
            monitor.start()
            victim.reload()
            out["container_finished_at"] = victim.attrs["State"]["FinishedAt"]
            finished = datetime.fromisoformat(out["container_finished_at"][:26]+"+00:00").timestamp()
            while time.time()-t0 < 75:
                then = clock()
                active = topology()
                event = removal(nn,t0-1,addr)
                out["polls"].append(dict(at=iso(time.time()), live=sorted(active), removed=bool(event)))
                if active==survivors and event:
                    out["dead_event"] = event["log"]
                    m["detection_s"] = event["epoch"]-finished
                    m["detection_seen_s"] = time.time()-t0
                    break
                time.sleep(max(0,POLL-(clock()-then)))
            else:
                raise TimeoutError("no matching removeDeadDatanode event")
            confirmed = read("confirmed")
            for f in jobs:
                f.result()
            down = check("confirmed",survivors)
            m["confirmed_missing_copies"] = down["under_replicated"]
            # Fixed additional observation interval for background replication.
            until = clock()+4
            while clock()<until:
                time.sleep(POLL)
                down = check("down",survivors)
            m["down_under_replicated"] = down["under_replicated"]
            m["down_no_live_location"] = down["unavailable"]
            m["added_live_replicas"] = sum(len((set(b["locations"]) & survivors) -
                set(pre["blocks"][n]["locations"])) for n,b in down["blocks"].items())
            write_json(path,out)
        finally:
            gate.set()
            stop.set()
            if monitor.ident is not None:
                monitor.join()
            restart = time.time()
            out["start_request"] = iso(restart)
            victim.start()
            try:
                while time.time()-restart < 120:
                    if len(topology())==3:
                        m["registration_s"] = time.time()-restart
                        break
                    time.sleep(POLL)
                else:
                    raise TimeoutError("DataNode failed to rejoin")
                store.map_ports()
                current = mapping(store)
                out["restored_nodes"] = current
                nodes = current
            finally:
                stop.set()
                if monitor.ident is not None:
                    monitor.join()
        if errors:
            raise RuntimeError(str(errors))
        # Measure metadata and content recovery concurrently.
        job = arms.submit(read,"restored")
        while time.time()-restart<120:
            after = check("restarted",set(current))
            if not after["under_replicated"] and after["replicas"]==len(files)*rf:
                m["replication_s"] = time.time()-restart
                break
            time.sleep(POLL)
        else:
            raise TimeoutError("replica count not restored")
        restored = job.result()
        while not restored["verified"] and time.time()-restart<120:
            time.sleep(POLL)
            restored=read("restored_"+str(len(stages)))
        if not restored["verified"] or topology()!=set(current):
            raise RuntimeError("recovery failed")
        def epoch(stamp):
            return datetime.fromisoformat(stamp).timestamp()
        m["recovery_s"] = epoch(restored["finish"])-restart
        m["recovery_verified_s"] = epoch(restored["verification_end"])-restart
        m["additional_read_wait_s"] = 0 if confirmed["verified"] else m["recovery_s"]
        m["restored_under_replicated"] = after["under_replicated"]
        series = sorted([*probes,stages["retry"],confirmed,restored],key=lambda r:r["start"])
        failures = [r for r in series if not r["ok"]]
        last = max((epoch(r["start"]) for r in failures),default=t0)
        upper = min((epoch(r["finish"]) for r in series if r["ok"] and epoch(r["start"])>=last),
                    default=None)
        m.update(outage_lower_s=max(0,last-t0),outage_upper_s=upper-t0 if upper else None,
                 failed_probes=len([p for p in probes if not p["ok"]]), probes=len(probes))
        out["valid"] = True


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder",type=Path,default=ROOT/"docs/benchmark/phase_1_fault")
    folder=parser.parse_args().folder/"raw"
    folder.mkdir(parents=True,exist_ok=True)
    files=dataset()
    ensure(3)
    for seq,rf in enumerate(ORDER,1):
        run=ORDER[:seq].count(rf)
        path=folder/f"rf{rf}-{run}.json"
        if path.exists():
            if json.loads(path.read_bytes())["valid"]:
                continue
            raise RuntimeError("preserve failed trial and inspect "+str(path))
        record=dict(rf=rf,run=run,sequence=seq,valid=False,metrics={},reads={},placements=[],
                    probes=[],polls=[],errors=[],expected_sha256=EXPECTED,
                    manifest_sha256=sha256((REFERENCE/"manifest.json").read_bytes()).hexdigest())
        store=HDFS(3,rf)
        try:
            execute(store,files,record,path)
        except Exception as exc:
            record["errors"].append(repr(exc))
            raise
        finally:
            write_json(path,record)
            store.close()
        print(path,record["metrics"],flush=True)


if __name__=="__main__":
    main()
