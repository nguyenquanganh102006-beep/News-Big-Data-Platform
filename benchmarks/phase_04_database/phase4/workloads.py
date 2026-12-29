"""Execute immutable database requests. The oracle never runs inside a timer."""
from concurrent.futures import ThreadPoolExecutor
from math import ceil
import multiprocessing
import os
from statistics import mean
import threading
from time import perf_counter as clock, sleep

from .model import TABLES, apply, candidates, digest, empty, micros, open_adapter, validate
from .resource_monitor import Monitor


def matrix(mode,size):
    yield "D0","equivalence",1
    if mode=="correctness":
        return
    for case in ("single","batch"):
        yield "D1",case,1
    for case in ("4","72"):
        yield "D2",case,1
    yield "D3","corrections",1
    # D5 combines the identical D1-D3 and single-reader probes across sizes.
    yield "D4","read",1
    if size not in ("M","smoke","pilot"):
        return
    for n in ((1,) if size=="smoke" else (1,5,10)):
        if n!=1:
            yield "D4","read",n
        yield "D4","mixed",n
    for fault in ("before","after","interrupted_batch"):
        yield "D6",fault,1


def require(value,reason):
    if not value:
        raise ValueError(reason)


def load(db,state):
    db.reset()
    # Setup is private, before readers attach. Bound BSON and transaction sizes.
    for t in TABLES:
        pairs = list(state[t].items())
        for i in range(0,len(pairs),100):
            chunk = empty()
            chunk[t] = dict(pairs[i:i+100])
            db.write(chunk)
    require(validate(db.export())==validate(state),"initial state")


def probe(q):
    from events.adapter import prepare_article
    return prepare_article(q["input"],q["input"]["article_key"])


def check(db,tape):
    for name in ("stream","full"):
        load(db,tape[name])
        times = [micros(e["anchor_published_at"]) for e in tape[name]["events"].values()]
        require(bool(times),"no event coverage")
        from collections import Counter
        totals = Counter(e["province"] for e in tape[name]["events"].values())
        require(dict(db.summary(min(times),max(times)))==totals,"serving summary")
        for e in list(tape[name]["events"].values())[:8]:
            require(db.details(e["event_id"])==[e],"detail")
            start = micros(e["anchor_published_at"])
            require(e in db.catalog(e["province"],start,start),"inclusive lookup")
        db.write(tape[name] if len(tape[name]["articles"])<100 else chunk_for_replay(tape[name]))
        require(validate(db.export())==validate(tape[name]),"idempotence")
    for label,delta,goal in tape["changes"]:
        db.write(delta)
        require(validate(db.export())==goal,label)
    for hours in ("4","72"):
        load(db,tape["catalogs"][hours])
        for q in tape["queries"][hours]:
            require(q["input"]["article_key"] not in tape["catalogs"][hours]["articles"],"probe leakage")
            result,_ = candidates(db,probe(q),int(hours))
            require(digest(result)==digest(q["expected"]),"candidate set")
    load(db,tape["base"])
    for delta in tape["writes"]:
        db.write(delta)
    require(validate(db.export())==tape["final"],"mixed write")
    # Attempt to violate the anchor uniqueness constraint. A client-side error
    # only counts if the original transaction remains intact.
    event = next(iter(db.export()["events"].values()))
    bad = empty()
    bad["events"]["collision"] = dict(event,event_id="collision")
    try:
        db.write(bad)
    except Exception:
        require(validate(db.export())==tape["final"],"constraint rollback")
    else:
        raise ValueError("duplicate anchor accepted")


def chunk_for_replay(state):
    delta = empty()
    for t,values in state.items():
        delta[t] = dict(list(values.items())[:8])
    return delta


def crash(engine,name,delta,case):
    db = open_adapter(engine,name)
    db.write(delta,interrupt=False if case=="after" else case)
    os._exit(72)


def batch(ops):
    merged = empty()
    for delta in ops:
        for t in merged:
            merged[t].update(delta[t])
    return merged


def recover(engine,name,tape,case):
    delta = batch(tape["writes"]) if case=="interrupted_batch" else next(
        d for d in tape["writes"] if d["events"])
    if case=="interrupted_batch":
        require(bool(delta["events"]),"partial batch requires an event")
    child = multiprocessing.get_context("spawn").Process(target=crash,args=(engine,name,delta,case))
    child.start()
    child.join(60)
    if child.is_alive():
        child.kill()
        child.join()
        raise TimeoutError("fault child timed out")
    require(child.exitcode==(72 if case=="after" else 71),"fault point not reached")
    start = clock()
    db = open_adapter(engine,name)
    try:
        state = {t:dict(v) for t,v in tape["base"].items()}
        original = validate(state)
        apply(state,delta)
        updated = validate(state)
        require(validate(db.export())==(updated if case=="after" else original),"lost or torn transaction")
        retries = 0
        while True:
            try:
                db.write(delta)
                break
            except Exception as exc:
                if (engine!="mongodb" or clock()-start>90 or
                        not getattr(exc,"has_error_label",lambda _:False)("TransientTransactionError")):
                    raise
                retries += 1
                sleep(min(.1*retries,1))
        db.write(delta)
        require(validate(db.export())==updated,"replay inconsistency")
        return {"recovery_s":clock()-start,"replay_retries":retries,"committed_losses":0,"duplicate_outputs":0}
    finally:
        db.close()


def concurrent(db,tape,n,mixed):
    gate = threading.Barrier(n+int(mixed),timeout=20)
    events = list(tape["base"]["events"].values())
    probes = [probe(q) for q in tape["queries"]["72"]]
    def reader(i):
        times = []
        gate.wait()
        start = clock()
        j = 0
        while j<6 or clock()-start<2:
            e = events[(i+j)%len(events)]
            ts = micros(e["anchor_published_at"])
            lo,hi = ts-72*3600000000,ts
            t = clock()
            k = j%6
            if k==0:
                db.catalog(e["province"],lo,hi)
            elif k==1:
                db.catalog(...,lo,hi)
            elif k==2:
                require(db.details(e["event_id"]),"missing stable event")
            elif k==3:
                db.members([e["event_id"]],-2**62,2**62)
            elif k==4:
                candidates(db,probes[j%len(probes)],72)
            else:
                db.summary(lo,hi)
            times.append(1000*(clock()-t))
            j+=1
        return times,clock()-start
    def writer():
        gate.wait()
        start = clock()
        times = []
        for i,delta in enumerate(tape["writes"][:8]):
            sleep(max(0,start+i*.2-clock()))
            t = clock()
            db.write(delta)
            times.append(1000*(clock()-t))
        return times
    with ThreadPoolExecutor(n+int(mixed)) as pool:
        readers = [pool.submit(reader,i) for i in range(n)]
        w = pool.submit(writer) if mixed else None
        results = [f.result() for f in readers]
        wt = w.result() if w else []
    return [x for times,_ in results for x in times],wt,max(t for _,t in results)


def percentiles(samples):
    xs = sorted(samples)
    return {f"latency_p{p}_ms":xs[ceil(p*len(xs)/100)-1] for p in (50,95,99)} if xs else {}


def execute(engine,name,tape,family,scenario,n):
    init = clock()
    db = open_adapter(engine,name)
    version = db.version
    metrics = {}
    try:
        db.initialize()
        metrics["startup_s"] = clock()-init+float(os.getenv("PHASE4_STARTUP_SECONDS") or 0)
        if family=="D0":
            monitor = Monitor()
            try:
                check(db,tape)
            finally:
                metrics.update(monitor.finish())
            require(not metrics["oom_events"] and not metrics["swap_peak_bytes"],"resource anomaly")
            return metrics,version
        setup = clock()
        key = "base" if family in ("D1","D4","D6") else "stream" if scenario=="4" else "full"
        initial = tape["catalogs"][scenario] if family=="D2" else tape[key]
        load(db,initial)
        expected = {t:dict(v) for t,v in initial.items()}
        metrics["initial_articles"] = len(initial["articles"])
        metrics["initial_events"] = len(initial["events"])
        goal = validate(expected)
        if family=="D6":
            db.close()
            db = None
        if family=="D2":
            queries = [(probe(q),q["expected"]) for q in tape["queries"][scenario]]
            examples = {}
            for article,_ in queries:
                examples.setdefault(article["province"] is None,article)
            metrics["plans"] = [db.explain(a["province"],micros(a["published_at"])-int(scenario)*3600000000,
                                            micros(a["published_at"])) for a in examples.values()]
        metrics["setup_s"] = clock()-setup
        samples,observed = [],[]
        monitor = Monitor()
        start = clock()
        try:
            if family=="D1":
                ops = tape["writes"]
                groups = ops if scenario=="single" else [batch(ops[i:i+8]) for i in range(0,len(ops),8)]
                by_decision = {}
                for delta in groups:
                    t = clock()
                    db.write(delta)
                    samples.append((clock()-t)*1000)
                    if scenario=="single":
                        labels = {(v["link"] or {}).get("decision","review")
                                  for v in delta["articles"].values() if v}
                        category = next(iter(labels)) if len(labels)==1 else "mixed"
                        by_decision.setdefault(category,[]).append(samples[-1])
                elapsed = clock()-start
                for category,series in by_decision.items():
                    metrics[category+"_n"] = len(series)
                    metrics[category+"_p95_ms"] = percentiles(series)["latency_p95_ms"]
                metrics.update(transactions_s=len(groups)/elapsed,articles_s=len(ops)/elapsed,
                               events_s=len(set().union(*(set(op["events"]) for op in ops))
                                            -set(expected["events"]))/elapsed)
                goal = tape["final"]
            elif family=="D2":
                components = []
                for a,truth in queries:
                    t = clock()
                    result,stats = candidates(db,a,int(scenario))
                    samples.append((clock()-t)*1000)
                    components.append(stats)
                    observed.append((result,truth))
                metrics.update(queries_s=len(samples)/(clock()-start),
                               **{k:mean(r[k] for r in components) for k in components[0]})
            elif family=="D3":
                for label,delta,goal in tape["changes"]:
                    t = clock()
                    if label=="reprocess" and not any(delta.values()):
                        k = next(iter(tape["changes"][0][1]["revisions"].values()))["article"]
                        require(db.article_fingerprint(k)==expected["articles"][k]["input_fingerprint"],"version")
                    else:
                        db.write(delta)
                    samples.append((clock()-t)*1000)
                    metrics[label+"_ms"] = samples[-1]
                    apply(expected,delta)
                metrics["operations_s"] = 1000*len(samples)/sum(samples)
                metrics["logical_mutations"] = sum(len(changes) for _,op,_ in tape["changes"] for changes in op.values())
            elif family=="D4":
                samples,wt,span = concurrent(db,tape,n,scenario=="mixed")
                metrics.update(queries_s=len(samples)/span,writer_count=len(wt),
                               writer_latency_ms=wt)
                if wt:
                    metrics["writer_p95_ms"] = percentiles(wt)["latency_p95_ms"]
                for op in tape["writes"][:len(wt)]:
                    apply(expected,op)
                goal = validate(expected)
            else:
                metrics.update(recover(engine,name,tape,scenario))
        finally:
            metrics["duration_s"] = clock()-start
            metrics.update(monitor.finish())
        metrics.update(percentiles(samples),samples=len(samples))
        require(not metrics["oom_events"] and not metrics["swap_peak_bytes"],"resource anomaly")
        require(all(digest(result)==digest(truth) for result,truth in observed),"candidate mismatch")
        if db:
            metrics["storage_bytes"],metrics["index_bytes"] = db.size()
            metrics["state_hash"] = validate(db.export())
            require(metrics["state_hash"]==goal,"logical checksum")
        return metrics,version
    finally:
        if db:
            db.close()
