"""Serial, resumable Phase 3 extension. Original sessions remain read-only."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time
import traceback
from uuid import uuid4

from phase3.analysis import percentile
from phase3.extension_plan import (ROOT, OUTPUT, MANIFEST, INIT_LIMIT, AUDIT_LIMIT, DRAIN_LIMIT,
                                   plans, schedule, replay, digest)
from phase3.extension_state import DATA, checksum
from phase3.load_metrics import LoadMonitor
from phase3.metrics import summarize
from phase3.runner import WORK, Session, save, wait
from phase3.scenarios import scenarios


class Experiment(Session):
    def start(self):
        start = time.time()
        self.child = subprocess.Popen([sys.executable,"-u","-m","phase3.extension_worker",
                                       str(self.root),self.engine,str(self.tuning)],start_new_session=True)
        wait(lambda:self.alive() and (self.root/"ready").exists())
        return time.time()-start

    def barrier(self, msg, marker, limit):
        tmp = self.root/"partial"
        tmp.write_text(msg)
        tmp.replace(self.root/"command")
        wait(lambda:self.alive() and marker.exists(),limit)
        if marker.name=="audit":
            wait(lambda:self.alive() and marker.read_bytes().endswith(b"}"),limit)

    def measure_load(self, plan, out):
        spec = replay(plan)
        uid = out["run_id"]
        directory = self.root/uid
        directory.mkdir()
        save(directory/"plan",spec)
        init = time.time()
        self.barrier(uid,directory/"loaded",INIT_LIMIT)
        out["state_init_seconds"] = time.time()-init
        records = directory/"records"
        seconds = plan["seconds"]
        begin = time.time()
        mon = LoadMonitor(directory,self.root/"checkpoint",begin)
        seen, cursor = [], 0
        try:
            with ThreadPoolExecutor(1) as pool:
                future = pool.submit(self.producer.send,uid,spec)
                deadline = begin+(seconds or 0)+DRAIN_LIMIT
                while True:
                    self.alive()
                    if future.done():
                        future.result()
                    if records.exists():
                        with records.open("rb") as f:
                            f.seek(cursor)
                            for line in f:
                                if not line.endswith(b"\n"):
                                    break
                                cursor += len(line)
                                seen.append(json.loads(line))
                    if len(seen)>=plan["count"] and time.time()>=self.producer.sent[0]+(seconds or 0):
                        break
                    if time.time()>deadline:
                        raise TimeoutError("sustained drain limit")
                    time.sleep(.05)
                pairs = future.result()
        finally:
            out.update(mon.finish())
            out.update(processed_message_count=len(seen),messages=seen,
                       sent_count=len(self.producer.sent))
        if [m["seq"] for m in seen]!=spec["indices"]:
            raise ValueError("out of order or duplicate receipt")
        start = pairs[0][0]
        elapsed = max(seen[-1]["end"]-start,seconds or 0)
        out.update(duration=elapsed,send_ack_seconds=[[s-start,a-start] for s,a in pairs])
        out.update(summarize(seen,elapsed))
        out.update(mon.analyze(seen,pairs,plan["rate"],seconds))
        lag, depth = [],0
        for stamp,delta in sorted([(s,1) for s,_ in pairs]+[(m["end"],-1) for m in seen]):
            depth += delta
            lag.append([stamp-start,depth])
        out.update(lag=lag,consumer_lag_peak=out["lag_peak"])
        validation = time.time()
        self.barrier("audit",directory/"audit",AUDIT_LIMIT)
        audit = json.loads((directory/"audit").read_bytes())
        ids = audit.pop("ids")
        for m,(active,size) in zip(seen,audit.pop("activity"),strict=True):
            m.update(active_l2=active,candidate_index_count=size)
        expected = {item["article_key"] for item in self.producer.corpus["stream"][:plan["count"]]}
        out.update(audit=audit,missing_count=len(expected-set(ids)),duplicate_count=len(ids)-len(set(ids)),
                   output_count=len(ids),state_bytes=(directory/"state.duckdb").stat().st_size,
                   validation_time=time.time()-validation, checkpoint_duration=None,
                   checkpoint_bytes=out["checkpoint_final_bytes"])
        for key in ("dense_calls","dense_chunks","entered_l2","duplicate","skipped"):
            out[key] = sum(m[key] for m in seen)
        out["entered_l1"] = len(seen)
        for key in ("l1_lookup","l1_decision","active_l1","active_l2","candidates","dense_ms"):
            vals = [m[key] for m in seen if m[key] is not None]
            out[key+"_avg"] = statistics.mean(vals) if vals else None
            out[key+"_p95"] = percentile(vals,95)
            out[key+"_max"] = max(vals,default=None)
        out["retrieval_count"] = sum(m["candidates"] is not None for m in seen)
        out["dense_article_count"] = sum(m["dense_calls"]>0 for m in seen)
        return (all(audit["checks"].values()) and len(expected)==len(ids)==plan["count"]
                and expected==set(ids) and not depth and not out["duplicate_count"])


def manifest(corpus):
    h = checksum(DATA)
    snapshots = {}
    for key in ("5000","20000","diag"):
        path = WORK/f"history{key}.duckdb"
        meta = json.loads(path.with_suffix(".meta").read_bytes())
        if meta["file_hash"]!=checksum(path) or meta["corpus_hash"]!=h:
            raise ValueError("unexpected snapshot")
        snapshots[key] = meta
    return dict(schema=1,dataset_hash=h,plans=list(plans()),repeats=2,random_seed=31,
                tuning=json.loads((ROOT/"locked.json").read_text()),resource_budget="4CPU-5GiB",
                initial_state=snapshots,windows_h=dict(l1=24,l2=4,batch=72),
                input_keys={p["scenario"]:digest([r["article_key"] for r in corpus[p["source"]][:p["count"]]])
                            for p in plans()},timeout_s=dict(init=INIT_LIMIT,drain=DRAIN_LIMIT,audit=AUDIT_LIMIT),
                hashes={p:checksum(ROOT/p) for p in ("compose.yaml","pipeline.py","producer.py","worker.py",
                    "load_metrics.py","extension_plan.py","extension_worker.py","engines/flink.py",
                    "engines/quix.py","engines/spark.py","engines/FlinkBridge.java")})


def attempt(conf, corpus, plan, engine, repeat, mode, retry):
    family,label = plan["benchmark_id"],plan["scenario"]
    directory = OUTPUT if mode=="extension" else OUTPUT.parent/mode
    directory.mkdir(parents=True,exist_ok=True)
    key = f"{engine}-{family}-{label}-{repeat}"
    uid = key+"-"+uuid4().hex[:12]
    config_hash = digest([conf,engine,plan])
    prior = [json.loads(f.read_bytes()) for f in directory.glob(key+"-*.json")]
    if any(r["config_hash"]!=config_hash for r in prior):
        raise RuntimeError("changed config requires separate session")
    if any(r["status"]=="completed" for r in prior):
        return
    if prior and not retry:
        print("Prior attempt retained",key)
        return
    ref = None
    if engine!="S0" or repeat>1:
        for path in directory.glob(f"S0-{family}-{label}-1-*.json"):
            row = json.loads(path.read_bytes())
            if row["status"]=="completed" and row["config_hash"]==digest([conf,"S0",plan]):
                ref = row
                break
    tuning = conf["tuning"][engine]
    meta = conf["initial_state"][plan["snapshot"]]
    out = dict(engine=engine,benchmark_id=family,scenario=label,run_id=uid,repeat_id=repeat,
               mode=mode,config_hash=config_hash,tuning=tuning,dataset_hash=conf["dataset_hash"],
               dataset_version="extreme-extension-v1",random_seed=31,resource_budget=conf["resource_budget"],
               git_commit=os.environ["GIT_COMMIT"],historical_article_count=meta["history"],
               historical_event_count=meta["counts"]["events"],initial_state_hash=meta["logical_hash"],
               input_message_count=plan["count"],offered_rate=plan["rate"],measurement_seconds=plan["seconds"],
               status="failed",correctness_status="pending",error_message=None,started_at=time.time())
    print("Starting",uid,flush=True)
    session = None
    try:
        if not ref and (engine!="S0" or repeat>1):
            out.update(status="blocked",error_message="No valid S0 reference")
            return
        session = Experiment(engine,tuning,dict(corpus,stream=corpus[plan["source"]]))
        out.update(topic=session.root.name,startup_time=session.start())
        warm = scenarios("pilot",31)[0]
        if family=="B4":
            warm["indices"],warm["delays"] = warm["indices"][:4],warm["delays"][:4]
        if not session.measure(warm,dict(run_id="warm-"+uid,mode="warm")):
            raise RuntimeError("warmup validation failed")
        ok = session.measure_load(plan,out)
        reference = ref["audit"] if ref else out["audit"]
        ok = ok and reference==out["audit"]
        out.update(reference_run=ref["run_id"] if ref else uid,
                   membership_equal=reference["hashes"]["membership"]==out["audit"]["hashes"]["membership"],
                   incorrect_assignments=0 if ok and ref else None,
                   correctness_status="pass" if ok else "fail",
                   status="completed" if ok else "incorrect")
        if family=="B7" and not out["producer_ok"]:
            out.update(status="failed",error_message="producer/broker outside tolerance")
    except Exception as exc:
        traceback.print_exc()
        out.update(status="timeout" if isinstance(exc,TimeoutError) else "failed",error_message=repr(exc))
    finally:
        if out["status"]!="completed":
            out["classification"] = "Failed"
        out["finished_at"] = time.time()
        save(directory/(uid+".json"),out)
        print(uid,out["status"],out.get("classification"),flush=True)
        if session:
            session.stop()
            session.producer.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage",choices=["smoke","lock","diagnostic","official"])
    parser.add_argument("--retry",action="store_true")
    args = parser.parse_args()
    corpus = json.loads(DATA.read_bytes())
    conf = manifest(corpus)
    if args.stage=="smoke":
        smoke = dict(next(plans()),count=4)
        for engine in ("S0","S1","S2","S3","S4"):
            attempt(conf,corpus,smoke,engine,1,"extension_smoke",args.retry)
        return
    if args.stage=="lock":
        for engine in conf["tuning"]:
            if not any(json.loads(p.read_bytes())["status"]=="completed"
                       for p in (OUTPUT.parent/"extension_smoke").glob(engine+"-*.json")):
                raise RuntimeError("smoke incomplete "+engine)
        if not MANIFEST.exists():
            save(MANIFEST,conf)
    if json.loads(MANIFEST.read_bytes())!=conf:
        raise RuntimeError("manifest mismatch")
    if args.stage=="diagnostic":
        diag = dict(next(plans()),scenario="diagnostic",snapshot="diag",source="diagnostic",
                    count=len(corpus["diagnostic"]))
        for engine in conf["tuning"]:
            attempt(conf,corpus,diag,engine,1,"extension_diagnostic",args.retry)
    if args.stage=="official":
        # Execution order only. Keep the immutable workload and hashes intact.
        for plan,engine,repeat in sorted(schedule(),key=lambda item:item[0]["benchmark_id"]!="B7"):
            attempt(conf,corpus,plan,engine,repeat,"extension",args.retry)


if __name__=="__main__":
    main()
