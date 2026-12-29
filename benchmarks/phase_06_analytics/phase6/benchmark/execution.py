"""V3 request schedule and revision-aware validation. No result cache in a timed query."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from threading import Timer
from time import perf_counter
import os

from phase6 import v2
from phase6.v2.updates import EXTRA_ID, target_event
from phase6.engines import NATIVE
from phase6.inventory import digest
from phase6.synchronization.source import now
from phase6.validation import compare
from .monitor import boundary, summary
from .queries import hybrid
from .trace import apply_trace, readback, revisions
from .workloads import CONFIG, sequence


def schedule(record, frames):
    scenario = record["scenario"]
    if scenario=="catalog":
        catalog = v2.catalog()
        return [(q,catalog[q]["params"]) for q in sequence(record) if q!="AQ8"]
    if scenario in ("refresh","sync"):
        return []
    from phase6.engines.performance import requests
    variants = defaultdict(list)
    for q,p in requests(frames, CONFIG["seed"]):
        variants[q].append(p)
    plan = []
    counts = defaultdict(int)
    for q in sequence(record):
        if not variants[q]:
            raise ValueError("No parameters for "+q)
        plan.append((q, variants[q][counts[q]%len(variants[q])]))
        counts[q] += 1
    return plan


def query(engine, q, params, frames):
    with engine.pin():
        if q=="AQ6.H1" and isinstance(params,list):
            rows = [r for p in params for r in engine.execute_query(q,p)]
        elif q in NATIVE or q.startswith("Q") or q=="AQ6.H2":
            rows = engine.execute_query(q,params if not isinstance(params,str) else {})
        else:
            rows = hybrid(engine,q,params,frames)
        return rows,engine.get_watermark()


def check_result(q, expected, actual):
    if not compare(expected, actual, ordered=q in ("AQ8","Q7","Q8")):
        raise ValueError("Incorrect result "+q)


def run_cell(engine,frames,record,source=None):
    from phase6.engines.performance import reference_query
    scenario = record["scenario"]
    refresh = scenario=="refresh"
    direct_setup = refresh and engine.direct
    plan = schedule(record,frames)
    unique = {digest(item):item for item in plan}
    trace = list(revisions(frames,scenario=="sync")) if scenario in ("catalog","sync","read_write") else []
    expected = {}
    probes = [EXTRA_ID,target_event(frames["events"])["event_id"]] if trace else []
    for i,state in enumerate([frames]+[state for _,state in trace]):
        if not i or scenario=="read_write":
            for key,(q,p) in unique.items():
                expected[i,key] = v2.expected(q) if scenario=="catalog" else reference_query(state,q,p)
        if i:
            expected[i,"check"] = reference_query(state,"Q1",{})
            expected[i,"details"] = [reference_query(state,"Q8",{"event_id":eid}) for eid in probes]
    record["sequence_sha256"] = digest(plan)
    record["warmup_requests"] = 0
    if direct_setup:
        boundary(record,"start")
        provision_start = perf_counter()
    mark = record["watermark"]
    if source:
        record["initial_commit"] = source.commit(frames,full=True)
        mark = record["initial_commit"]["commit"]
    record["initial_watermark"] = mark
    marks = {mark:0}
    t = perf_counter()
    engine.prepare_dataset(source.read() if source else frames,mark)
    record["initial_load_ms"] = (perf_counter()-t)*1000
    if engine.get_watermark()!=mark:
        raise ValueError("Initial watermark mismatch")
    for _ in range(record["warmups"]):
        for key,(q,p) in unique.items():
            rows,stamp = query(engine,q,p,frames)
            if stamp!=mark:
                raise ValueError("Warm-up revision")
            check_result(q,expected[0,key],rows)
            record["warmup_requests"] += 1
            if record["stage"]=="pilot" and key not in record["plans"]:
                record["plans"][key] = dict(qid=q,params=p,last_plan=str(engine.explain(q))[:12000])

    pending = []
    def request(item):
        q,params = item
        sample = dict(qid=q,params=params,ok=False,started=now(),error=None)
        deadline = CONFIG["timeout_s"]*(max(1,len(trace)) if q=="AQ8" else 1)

        def abort():
            from .resume import session,atomic
            if "session" in record:
                path = session(record["session"])/record["run_key"]/(record["run_id"]+".timeout")
                atomic(path,dict(qid=q,timeout_s=deadline,run_key=record["run_key"]))
                os._exit(124)

        timer = Timer(deadline,abort)
        timer.daemon = True
        timer.start()
        start = perf_counter()
        try:
            if q=="AQ8":
                result = apply_trace(engine,source,record,trace,plan,request,marks,probes)
                stamp = engine.get_watermark()
            elif q=="B7":
                engine.refresh(source.read(),mark)
                record["full_refresh_ms"] = (perf_counter()-start)*1000
                result,stamp = [],engine.get_watermark()
            else:
                result,stamp = query(engine,q,params,frames)
            sample.update(ms=(perf_counter()-start)*1000,watermark=stamp,finished=now())
            if sample["ms"]>deadline*1000:
                raise TimeoutError(q)
            pending.append((sample,item,result))
        except Exception as exc:
            sample.update(error=type(exc).__name__,ms=(perf_counter()-start)*1000)
            raise
        finally:
            timer.cancel()
            record["samples"].append(sample)

    if not direct_setup:
        boundary(record,"start")
    start = provision_start if direct_setup else perf_counter()
    try:
        if refresh:
            if direct_setup:
                record["full_refresh_status"] = "NOT_APPLICABLE"
            else:
                request(("B7",{}))
        elif scenario=="mixed":
            with ThreadPoolExecutor(max_workers=record["users"]) as pool:
                list(pool.map(request,plan))
        else:
            if scenario!="read_write":
                for item in plan:
                    request(item)
            if trace:
                request(("AQ8",{}))
    finally:
        elapsed = perf_counter()-start
        boundary(record,"stop")
    # Defer all oracle comparisons and output hashing until after the stop fence.
    for sample,item,result in pending:
        q = item[0]
        revision = marks[sample["watermark"]]
        if q=="AQ8":
            if revision!=len(trace):
                raise ValueError("Trace incomplete")
            if scenario=="catalog":
                check_result(q,v2.expected(q),result)
        elif q=="B7":
            if revision!=0:
                raise ValueError("Refresh revision")
            for name,frame in frames.items():
                key = "event_id" if name=="events" else "article_key"
                if not frame.sort(key).equals(engine.read_table(name).sort(key)):
                    raise ValueError("Rebuild mismatch "+name)
        else:
            check_result(q,expected[revision,digest(item)],result)
        sample.update(ok=True,result_hash=digest(result))
    if trace:
        readback(engine,trace[-1][1])
    samples = [s for s in record["samples"] if scenario!="read_write" or s["qid"]!="AQ8"]
    for i,u in enumerate(record["updates"],1):
        check_result("Q1",expected[i,"check"],u["observed"])
        for target,actual in zip(expected[i,"details"],u.pop("details"),strict=True):
            check_result("Q8",target,actual)
        u["stale_responses"] = sum(1 for s in samples if s["qid"]!="AQ8"
            and u["commit"]<=s["started"] and marks[s["watermark"]]==i-1)
    record["metrics"] = summary(samples,elapsed,CONFIG["min_p99_samples"])
    groups = defaultdict(list)
    for s in samples:
        groups[s["qid"]].append(s)
    record["per_query"] = {q:summary(group,elapsed,CONFIG["min_p99_samples"]) for q,group in groups.items()}
    record["storage"] = engine.measure_resources()
    if source:
        record["source_usage"] = source.usage()
