"""Single-engine supervisor. Warm service, independent run states and replay barriers."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import signal
import statistics
import subprocess
import sys
import time
import traceback
from uuid import uuid4

import duckdb
from phase3.producer import Producer, record
from phase3.scenarios import scenarios

HERE = Path(__file__).resolve().parent
WORK = Path("/work")
SIGNALS = HERE/"signals"
DEFAULT = dict(S0=1,S1=2,S2=.05,S3=1,S4=1)


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data,allow_nan=False))
    tmp.replace(path)


def wait(predicate, limit=120):
    start = time.time()
    while not predicate():
        if time.time()-start > limit:
            raise TimeoutError("timed out waiting for processor")
        time.sleep(.025)


class Session:
    child = None

    def __init__(self, engine, tuning, corpus):
        self.engine, self.tuning = engine, tuning
        self.root = WORK/("p3-"+uuid4().hex)
        self.root.mkdir()
        self.producer = Producer(self.root.name, corpus)

    def alive(self):
        if self.child.poll() is not None:
            raise RuntimeError(f"processor exit {self.child.returncode}")
        return True

    def start(self):
        ready = self.root/"ready"
        ready.unlink(missing_ok=True)
        start = time.time()
        self.child = subprocess.Popen([sys.executable,"-u","-m","phase3.worker",str(self.root),
                                       self.engine,str(self.tuning)],start_new_session=True)
        wait(lambda:self.alive() and ready.exists())
        return time.time()-start

    def stop(self, worker_only=False):
        if self.child:
            if worker_only:
                self.child.kill()
                self.child.wait()
            try:
                os.killpg(self.child.pid,signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.child.wait()
            self.child = None

    def command(self, text, marker):
        marker.unlink(missing_ok=True)
        temp = self.root/"partial"
        temp.write_text(text)
        temp.replace(self.root/"command")
        wait(lambda:self.alive() and marker.exists() and (marker.name!="audit" or marker.stat().st_size>0))

    def measure(self, plan, out):
        from phase3.metrics import Monitor, summarize
        uid = out["run_id"]
        d = self.root/uid
        d.mkdir()
        save(d/"plan",plan)
        state_start = time.time()
        self.command(uid,d/"loaded")
        out["state_init_seconds"] = time.time()-state_start
        n = len(plan["indices"])
        label = plan["scenario"]
        failure = restored = None
        lag = []
        monitor = Monitor()
        begin = time.time()
        self.producer.sent = []
        try:
            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(self.producer.send,uid,plan)
                if not n:
                    time.sleep(30 if out["mode"]=="full" else 2)
                records = {}
                while len(records)<n:
                    self.alive()
                    now = time.time()
                    if now-begin > sum(plan["delays"])+300:
                        raise TimeoutError("drain")
                    if future.done():
                        future.result()
                    if (d/"records").exists():
                        for line in (d/"records").read_bytes().splitlines(keepends=True):
                            if line.endswith(b"\n"):
                                m = json.loads(line)
                                records.setdefault(m["seq"],m)

                    if failure is None and (d/"fault").exists():
                        failure = float((d/"fault").read_text())
                        out["failure_detection_time"] = time.time()-failure
                        self.stop(label.startswith("F1"))
                        out["restart_time"] = self.start()
                        self.command(uid,d/"loaded")
                        restored = time.time()
                    elif label in ("F5","F6") and failure is None and len(self.producer.sent)>=max(1,n//4):
                        request = SIGNALS/(uid+"."+label)
                        request.touch()
                        wait(lambda:request.with_suffix(".paused").exists(),15)
                        failure = float(request.with_suffix(".paused").read_text())
                    time.sleep(.04)
                pairs = future.result()
                if label in ("F5","F6"):
                    wait(lambda:request.with_suffix(".restored").exists(),15)
                    restored = float(request.with_suffix(".restored").read_text())
                end = time.time()
        finally:
            out.update(monitor.finish())
        messages = [records[i] for i in range(n)]
        last = max((m["end"] for m in messages),default=end)
        duration = last - (pairs[0][0] if n else begin)
        if n:
            # Exact outstanding work at every release and durable completion,
            # including periods when the supervisor is restarting the engine.
            depth = 0
            changes = [(s,1) for s,a in pairs]+[(m["end"],-1) for m in messages]
            for stamp,delta in sorted(changes):
                depth += delta
                lag.append([stamp-begin,depth])
        out.update(summarize(messages,duration))
        out.update(messages=messages, duration=duration, lag=lag, processed_message_count=len(messages),
                   consumer_lag_peak=max((x[1] for x in lag), default=0),
                   achieved_input_rate=(n-1)/(pairs[-1][0]-pairs[0][0]) if n>1 else None,
                   backlog_drain_time=last-pairs[-1][0] if n else None,
                   send_ack_seconds=[[s-begin,a-begin] for s,a in pairs])
        if failure:
            out.update(failure_time=failure-begin,restored_time=restored-begin,
                       recovery_time=next((m["end"]-failure for m in messages if m["end"]>=restored and not m.get("replay")),None),
                       catchup_time=last-failure)
        if plan["benchmark_id"]=="B3":
            a,b = [x[1] for x in lag if x[0]<=duration/2],[x[1] for x in lag if x[0]>duration/2]
            out["sustainable"] = bool(a and b and n/duration>=.95*plan["rate"] and
                out["backlog_drain_time"]<=.05*duration and statistics.median(b)<=statistics.median(a)+1)
        if label in ("F5","F6") and (last<=restored or failure>=pairs[-1][0]):
            raise RuntimeError("service outage did not overlap replay and drain")
        self.command("audit",d/"audit")
        audit = json.loads((d/"audit").read_text())
        expected = {record(self.producer.corpus,i)["article_key"] for i in plan["indices"]}
        ids = audit.pop("ids")
        out.update(state_bytes=(d/"state.duckdb").stat().st_size,
                   checkpoint_bytes=sum(p.stat().st_size for p in (self.root/"checkpoint").rglob("*")
                                        if p.is_file() and not p.name.startswith(".")),
                   audit=audit,output_count=len(ids),missing_count=len(expected-set(ids)),
                   duplicate_count=len(ids)-len(set(ids)))
        return all(audit["checks"].values()) and expected==set(ids) and len(ids)==len(expected)


def execute(args, engine, repeat, folder, corpus, checksum):
    seed = args.seed
    locked = HERE/"locked.json"
    tuning = args.tuning or (json.loads(locked.read_text())[engine] if locked.exists() else DEFAULT[engine])
    if args.mode=="full" and (not locked.exists() or tuning!=json.loads(locked.read_text())[engine]):
        raise ValueError("full mode requires locked pilot parameters")
    plans = scenarios(args.mode,seed)
    session = None
    try:
        for plan in plans:
            family,label = plan["benchmark_id"],plan["scenario"]
            if args.benchmark not in ("all",family) or args.workload not in ("all",label):
                continue
            if args.history is not None:
                plan["history_n"] = args.history
            n = plan["history_n"]
            key = f"{engine}-{family}-{label}-{repeat}"
            prev = [json.loads(p.read_text()) for p in folder.glob(key+"-*.json")]
            if prev and not args.resume:
                raise ValueError("session already used")
            if any(p["dataset_hash"]!=checksum or p["random_seed"]!=seed or
                   p["historical_article_count"]!=n or p["mode"]!=args.mode or
                   (args.mode!="pilot" and p["tuning"]!=tuning) for p in prev):
                raise ValueError("resume incompatible with prior settings")
            if any(p["status"]=="completed" and p["tuning"]==tuning for p in prev):
                continue
            uid = key+"-"+uuid4().hex[:12]
            with duckdb.connect(str(WORK/f"history{n}.duckdb"),read_only=True) as db:
                count = db.execute("SELECT count(*) FROM canonical_events").fetchone()[0]
                initial_assigned = db.execute("SELECT count(*) FROM canonical_event_articles").fetchone()[0]
                initial_articles = db.execute("SELECT count(*) FROM canonical_articles").fetchone()[0]
            out = dict.fromkeys(("achieved_input_rate output_throughput latency_p50 latency_p95 latency_p99 "
                 "cpu_avg cpu_peak cpu_seconds ram_avg ram_peak consumer_lag_peak backlog_drain_time "
                 "recovery_time processed_message_count output_count duplicate_count missing_count error_message").split())
            config = json.dumps([plan,engine,tuning,args.budget],sort_keys=True)
            out.update(engine=engine,benchmark_id=family,scenario=label,run_id=uid,mode=args.mode,
                       repeat_id=repeat,random_seed=seed,dataset_version="extreme-p3-v1",dataset_hash=checksum,
                       config_hash=sha256(config.encode()).hexdigest(),git_commit=os.environ["GIT_COMMIT"],
                       resource_budget=args.budget,historical_article_count=n,historical_event_count=count,
                       input_message_count=len(plan["indices"]),offered_rate=plan["rate"],tuning=tuning,
                       status="failed",correctness_status="pending")
            print("Starting",uid,flush=True)
            try:
                if session is None:
                    session = Session(engine,tuning,corpus)
                    session.startup = session.start()
                    warm = scenarios("pilot",seed)[0]
                    warm["indices"],warm["delays"] = warm["indices"][:4],warm["delays"][:4]
                    session.measure(warm,dict(run_id="warm-"+uid,mode="warm"))
                out.update(startup_time=session.startup,topic=session.root.name)
                ok = session.measure(plan,out)
                ref = folder/("S0-"+key[3:]+"-*.json")
                if family=="B0":
                    counts = out["audit"]["counts"]
                    out["new_events"] = counts["events"]-count
                    out["attached_existing"] = counts["assigned"]-initial_assigned-out["new_events"]
                    out["valid_articles"] = counts["gold_articles"]-initial_articles
                    out["excluded_or_duplicate"] = out["output_count"]-out["valid_articles"]
                if engine!="S0" or repeat>1:
                    refs = [json.loads(p.read_text()) for p in folder.glob(ref.name)]
                    if engine=="S0":
                        refs = [json.loads(p.read_text()) for p in folder.glob(f"S0-{family}-{label}-1-*.json")]
                    baseline = next(r for r in refs if r["status"]=="completed")
                    ok = ok and baseline["audit"]==out["audit"]
                if family=="B5" and label!="F4" and args.mode=="full":
                    normal = next(json.loads(p.read_text()) for p in folder.glob(
                        f"S0-B4-history-400-{repeat}-*.json") if json.loads(p.read_text())["status"]=="completed")
                    out["fault_free_equivalent"] = normal["audit"]==out["audit"]
                    ok = ok and out["fault_free_equivalent"]
                out.update(status="completed" if ok else "incorrect",correctness_status="pass" if ok else "fail")
            except Exception as exc:
                traceback.print_exc()
                out.update(status="timeout" if isinstance(exc,TimeoutError) else "failed",error_message=repr(exc))
            save(folder/(uid+".json"),out)
            print(uid,out["status"],out["latency_p95"],flush=True)
            if out["status"]!="completed":
                return False
        return True
    finally:
        if session:
            session.stop()
            session.producer.close()


def main():
    parser = argparse.ArgumentParser()
    for name,default in dict(engine="all",benchmark="all",session="trial",mode="quick",budget="4CPU-5GiB",
                             workload="all",seed=31,repeats=1,retry=0).items():
        parser.add_argument("--"+name,default=default,type=type(default))
    parser.add_argument("--history",type=int,choices=(0,50,400,800))
    parser.add_argument("--tuning",type=float)
    parser.add_argument("--resume",action="store_true")
    args = parser.parse_args()
    if not re.fullmatch("[a-zA-Z0-9_-]+",args.session) or args.budget!="4CPU-5GiB":
        parser.error("invalid session or budget")
    folder = HERE/"results"/args.session
    folder.mkdir(exist_ok=True,parents=True)
    corpus = (WORK/"corpus.json").read_bytes()
    checksum = sha256(corpus).hexdigest()
    if checksum!="acf403ec53b805457819a17b939424ee894ee0decfe0495a67fb8b6dab87cebf":
        raise ValueError("corpus checksum changed")
    for repeat in range(1,args.repeats+1):
        for engine in DEFAULT if args.engine=="all" else [args.engine.upper()]:
            for attempt in range(args.retry+1):
                if execute(args,engine,repeat,folder,json.loads(corpus),checksum):
                    break
                args.resume = True
            else:
                raise SystemExit(1)


if __name__=="__main__":
    main()
