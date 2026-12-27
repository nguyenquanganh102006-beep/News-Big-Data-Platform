"""V2 supervisor. Official stage is locked pending explicit review."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from time import sleep,time
import traceback
from uuid import uuid4

from phase3.runner import save,wait
from phase3.load_metrics import LoadMonitor
from phase3.metrics import summarize
from phase3.v2.admission import Release
from phase3.v2.plans import HERE,ENGINES,suite,config

CG = Path("/sys/fs/cgroup")
OUT = HERE/"results"
LIMIT = 600


def digest(obj):
    return sha256(json.dumps(obj,sort_keys=True).encode()).hexdigest()


def quota():
    q,p = map(int,(CG/"cpu.max").read_text().split())
    if (q/p!=int(os.environ["V2_CPU"]) or q/p>8 or len(os.sched_getaffinity(0))<8
            or int((CG/"memory.max").read_text())!=5*2**30 or (CG/"memory.swap.max").read_text().strip()!="0"):
        raise RuntimeError("invalid cgroup limits")
    return int(q/p)


def stats():
    result = {}
    for name in ("cpu.stat","memory.events"):
        for line in (CG/name).read_text().splitlines():
            k,v = line.split()
            result[k] = int(v)
    return result


class Controller:
    child = None

    def __init__(self,root):
        self.root = root

    def alive(self):
        if self.child.poll() is not None:
            raise RuntimeError(f"worker exit {self.child.returncode}")
        return True

    def start(self):
        ready = self.root/"ready"
        ready.unlink(missing_ok=True)
        start = time()
        self.child = subprocess.Popen([sys.executable,"-u","-m","phase3.v2.worker",str(self.root)],
                                      start_new_session=True)
        wait(lambda:self.alive() and ready.exists(),150)
        return time()-start

    def stop(self):
        if self.child:
            try:
                os.killpg(self.child.pid,signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.child.wait()
            self.child = None


def run(out,rows,warm,plan,config):
    uid = out["run_id"]
    root = Path("/work")/uid
    root.mkdir()
    step = plan["fault"]
    save(root/"config",dict(config,history=plan["history"],fault=step,count=len(rows),warm=len(warm)))
    producer = Release(uid,config["partitions"])
    worker = Controller(root)
    ready = root/"loaded"
    try:
        out["startup_time"] = worker.start()
        producer.send(warm,0,{})
        wait(lambda:worker.alive() and ready.exists(),240)
        out["state_init_seconds"] = json.loads(ready.read_bytes())["seconds"]
        directory = root/("main-"+uid)
        start = time()
        before = stats()
        monitor = LoadMonitor(directory,root/"checkpoint",start)
        records = {}
        fault = restored = None
        limit = plan["duration"] or 0
        try:
            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(producer.send,rows,len(warm),plan)
                while True:
                    worker.alive()
                    if future.done():
                        future.result()
                    if (root/"records").exists():
                        for line in (root/"records").read_bytes().splitlines(keepends=True):
                            if line.endswith(b"\n"):
                                m = json.loads(line)
                                records.setdefault(m["seq"],m)
                    if not fault and (root/"fault").exists():
                        fault = time()
                        worker.stop()
                        ready.unlink(missing_ok=True)
                        out["restart_time"] = worker.start()
                        wait(lambda:worker.alive() and ready.exists(),180)
                        restored = time()
                        out["restored_position"] = json.loads(ready.read_bytes())["position"]
                    if step in ("F5","F6") and not fault and len(producer.sent)>=4:
                        path = HERE.parent/"signals"/(uid+"."+step)
                        path.touch()
                        wait(lambda:path.with_suffix(".paused").exists(),15)
                        fault = float(path.with_suffix(".paused").read_text())
                    elapsed = time()-(producer.sent[0][0] if producer.sent else start)
                    if len(records)==len(rows) and elapsed>=limit:
                        break
                    if elapsed>limit+LIMIT:
                        raise TimeoutError("drain limit")
                    sleep(.035 if rows else .5)
                pairs = future.result()
                if step in ("F5","F6"):
                    wait(lambda:path.with_suffix(".restored").exists(),15)
                    restored = float(path.with_suffix(".restored").read_text())
        finally:
            out.update(monitor.finish())
            out.update(processed_message_count=len(records),sent_count=len(producer.sent))
            after = stats()
            out.update(throttled_us=after["throttled_usec"]-before["throttled_usec"],
                       swap_bytes=int((CG/"memory.swap.current").read_text()),oom=after["oom"]-before["oom"],
                       cpu_cores=out["cpu_avg"]*out["resource_cpu"]/100,
                       peak_cores=out["cpu_peak"]*out["resource_cpu"]/100)
        messages = [records[i+len(warm)] for i in range(len(rows))]
        last = max((m["end"] for m in messages),default=time())
        first = pairs[0][0] if pairs else start
        duration = max(last-first,limit)
        out.update(duration=duration,messages=messages,partitions_used=sorted(set(producer.paths)),
                   send_ack_seconds=[[s-first,a-first] for s,a in pairs])
        if rows:
            out.update(summarize(messages,duration))
            out.update(monitor.analyze(messages,pairs,plan["rate"],plan["duration"]))
        if fault:
            out.update(recovery_time=next((m["end"]-fault for m in messages if m["end"]>=restored),None),
                       downtime=restored-fault,post_restore_lag=sum(s<=restored for s,a in pairs)
                       -sum(m["end"]<=restored for m in messages))
        if step in ("before","after","F5","F6") and (not fault or not out.get("recovery_time")):
            raise RuntimeError("fault boundary not observed")
        check = time()
        (root/"request").touch()
        wait(lambda:worker.alive() and (root/"audit").exists(),300)
        audit = json.loads((root/"audit").read_bytes())
        ids = audit.pop("ids")
        expected = {r["article_key"] for r in rows}
        out.update(audit=audit,output_count=len(ids),duplicate_count=len(ids)-len(set(ids)),
                   missing_count=len(expected-set(ids)),validation_time=time()-check,
                   state_bytes=sum(f.stat().st_size for f in root.rglob("*") if f.is_file()))
        return (expected==set(ids) and len(ids)==len(expected) and all(audit["checks"].values())
                and out["oom"]==0 and out.get("producer_ok") is not False)
    finally:
        worker.stop()
        producer.close()


def execute(mode,engine,repeat,plan,cfg,corpus):
    folder = OUT/mode
    folder.mkdir(exist_ok=True,parents=True)
    rows = [corpus[plan["source"]][i] for i in plan["indices"]]
    cpus = quota()
    key = f"v2-{engine}-{plan['benchmark_id']}-{plan['scenario']}-{repeat}-{cpus}"
    h = digest([plan,cfg,rows,cpus])
    for f in folder.glob(key+"-*.json"):
        prior = json.loads(f.read_bytes())
        if prior["config_hash"]==h and prior["status"]=="completed":
            return True
    uid = key+"-"+uuid4().hex[:10]
    out = dict(mode=mode,engine=engine,run_id=uid,repeat_id=repeat,config=cfg,config_hash=h,
               benchmark_id=plan["benchmark_id"],scenario=plan["scenario"],resource_cpu=cpus,
               dataset_hash=digest(rows),input_message_count=len(rows),historical_article_count=plan["history"],
               offered_rate=plan["rate"],started_at=time(),status="failed",correctness_status="pending",
               git_commit=os.environ["GIT_COMMIT"])
    print("Starting",uid,flush=True)
    try:
        ok = run(out,rows,corpus["pilot"][:4],plan,cfg)
        ref = HERE/"reports"/(mode+"-"+plan["scenario"]+"-reference.json")
        if mode=="edges" or plan["benchmark_id"]=="B0":
            ref = HERE/"reports/oracle.json"
        elif mode in ("bridge","recovery") or (plan["benchmark_id"]=="B4" and plan["history"]==5000):
            ref = next((HERE.parent/"results/extension").glob("S0-B4-history-5000-1-*.json"))
        if not ref.exists() and engine=="S0" and ok:
            save(ref,dict(audit=out["audit"],dataset_hash=out["dataset_hash"]))
        expected = json.loads(ref.read_bytes())
        out["reference"] = ref.name
        ok = ok and expected["audit"]==out["audit"]
        out.update(status="completed" if ok else "incorrect",correctness_status="pass" if ok else "fail")
    except Exception as exc:
        traceback.print_exc()
        out.update(error_message=repr(exc),status="timeout" if isinstance(exc,TimeoutError) else "failed")
    out["total_seconds"] = time()-out["started_at"]
    save(folder/(uid+".json"),out)
    print(uid,out["status"],out.get("latency_p95"),out["total_seconds"],flush=True)
    return out["status"]=="completed"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode",choices=["pilot","edges","recovery","bridge","official"])
    p.add_argument("--engine",choices=["all",*ENGINES],default="all")
    args = p.parse_args()
    mode = args.mode
    if mode=="official" and not (HERE/"official.approved").exists():
        p.error("165-run suite locked pending explicit approval")
    data = Path("/work/extended.json")
    meta = json.loads((HERE.parent/"reports/extension_manifest.json").read_bytes())
    if sha256(data.read_bytes()).hexdigest()!=meta["dataset_hash"]:
        raise ValueError("dataset changed")
    corpus = json.loads(data.read_bytes())
    if mode in ("edges","official"):
        corpus["edges"] = json.loads(Path("/work/v2edges.json").read_bytes())
    engines = ENGINES if args.engine=="all" else [args.engine]
    selected = HERE/"frozen.json"
    frozen = json.loads(selected.read_bytes()) if selected.exists() else {}
    if mode in ("official","bridge","recovery") and not frozen:
        raise RuntimeError("missing pilot lock")
    for plan in suite(mode):
        reps = 2 if mode=="pilot" else (3 if plan["benchmark_id"]=="B0" else 2) if mode=="official" else 1
        for engine in engines:
            for i in range(reps):
                cfg = config(engine,i) if mode=="pilot" else frozen.get(engine,config(engine,0))
                if not execute(mode,engine,i+1,plan,cfg,corpus) and mode=="official":
                    raise RuntimeError("review failure before resuming")


if __name__=="__main__":
    main()
