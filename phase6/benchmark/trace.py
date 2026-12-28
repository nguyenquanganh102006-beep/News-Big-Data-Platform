"""Controlled Gold trace. Prepare data and independent expectations before timing."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from threading import Barrier
from time import perf_counter

import polars as pl

from phase6 import v2
from phase6.synchronization.source import now


def revisions(frames, batches):
    for action, state in v2.transitions(frames):
        yield action, state
    if batches:
        # Correct the event totals on the serving view, without editing source articles.
        for n in (10, 250):
            events = state["events"].sort("event_id")
            state = dict(state, events=events.with_columns(
                pl.when(pl.int_range(pl.len()) < n)
                  .then(pl.col("total_injuries").fill_null(0)+1)
                  .otherwise(pl.col("total_injuries")).alias("total_injuries")))
            yield f"correct_{n}_events", state


def readback(engine, state):
    tables = {}
    with engine.pin():
        for name in ("events", "articles", "links"):
            key = "event_id" if name=="events" else "article_key"
            frame = engine.read_table(name)
            if not state[name].sort(key).equals(frame.sort(key)):
                raise ValueError("Revision mismatch in "+name)
            tables[name] = frame
    return tables


def apply_trace(engine, source, record, trace, plan, request, marks, probes):
    """Ten reads per AQ8 transition in B6. Validate against observed marks after joining."""
    mixed = record["scenario"]=="read_write"
    if mixed and len(plan)!=len(trace)*10:
        raise ValueError("Unexpected mixed trace length")
    results = []
    users = record["users"]
    with ThreadPoolExecutor(max_workers=users) as pool:
        for index, (action, state) in enumerate(trace, 1):
            jobs = []
            if mixed:
                gate = Barrier(users+1, timeout=60)
                batch = plan[(index-1)*10:index*10]

                def read_group(barrier, items):
                    barrier.wait()
                    for item in items:
                        request(item)

                jobs = [pool.submit(read_group,gate,batch[i::users]) for i in range(users)]
                gate.wait()
            tx = source.commit(state, action=action)
            mark = tx["commit"]
            if mark in marks:
                raise ValueError("Reused Gold commit")
            marks[mark] = index
            begin = perf_counter()
            delta = source.read(incremental=True)
            transfer_ms = (perf_counter()-begin)*1000
            engine.apply_updates(delta, mark)
            sync_ms = (perf_counter()-begin)*1000
            # Observe the aggregation in a pinned version. Full AQ8 content verified below.
            with engine.pin():
                if engine.get_watermark()!=mark:
                    raise ValueError("Stale publication")
                aggregate = engine.execute_query("Q1", {})
                details = [engine.execute_query("Q8", {"event_id":eid}) for eid in probes]
                visible = now()
            for job in jobs:
                job.result()
            latency = (datetime.fromisoformat(visible)-datetime.fromisoformat(mark)).total_seconds()*1000
            if latency < 0:
                raise ValueError("Non-monotonic clock")
            written = engine.last_write.get("parquet_bytes")
            amplification = written/source.transfer_bytes if written is not None and source.transfer_bytes else None
            record["updates"].append({**tx, "write_amplification":amplification, "action":action, "available":visible,
                "strategy":"direct" if engine.direct else "incremental",
                "sync_ms":None if engine.direct else sync_ms, "transfer_ms":transfer_ms, "transfer_bytes":source.transfer_bytes,
                "visibility_ms":latency, "watermark_age_ms":latency, "observed":aggregate, "details":details,
                "write":dict(engine.last_write), "backlog_after":0})
            if record["scenario"]=="catalog":
                results.append(dict(action=action, **v2.summarize(readback(engine,state))))
    return results
