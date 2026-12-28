"""One clean client process per cell repetition. Invoke via the guarded host launcher."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone
from itertools import groupby
from threading import Barrier
import json
import os
from time import perf_counter
from pathlib import Path
from uuid import uuid4

from phase6 import datasets,v2
from phase6.engines import create,NATIVE
from phase6.inventory import digest
from phase6.synchronization.source import Source,now
from phase6.validation import compare
from .monitor import Monitor,summary
from .queries import hybrid
from .resume import session,done,finish,require
from .workloads import CONFIG,cells,sequence


def targets(size,frames,ids):
    if size=="S":
        return {q:v2.expected(q) for q in set(ids)}
    # Build independently of every candidate, outside the measured region.
    from phase6.time_kpi import series,classify
    from phase6.reference import keywords
    from phase6.membership import run
    import polars as pl
    e,a,l,r,x,y=(frames[k] for k in datasets.NAMES)
    series_in=e.with_columns(pl.col("first_published_at").dt.date().alias("reported"),
        pl.col("incident_date").str.to_date("%Y-%m-%d",strict=False).alias("occurred"))
    cross=e.with_columns(pl.col("first_published_at").dt.strftime("%Y-%m").alias("month"),
        pl.struct("total_fatalities","total_injuries").map_elements(
        lambda v:classify(v["total_fatalities"],v["total_injuries"]),return_dtype=pl.String).alias("severity"))
    return {"AQ1.A1":[dict(events=e["event_id"].n_unique())],"AQ2.B1":series(series_in)[0],
            "AQ4.cross":cross.group_by("month","country","severity").agg(pl.len().alias("events")).to_dicts(),
            "AQ5.F3":run(e,a,l,r,y,x)["F3"]["rows"],
            "AQ6.H1":[keywords(a,l,p["term"],p["fold"],p["offset"],p["limit"])
                        for p in v2.catalog()["AQ6.H1"]["params"]]}


def query(engine,q,params,frames):
    with engine.pin():
        rows=engine.execute_query(q,{}) if q in NATIVE else hybrid(engine,q,params,frames)
        return rows,engine.get_watermark()


def updates(engine,source,frames,record,allowed,readers=None):
    results=[]
    for action,new in v2.transitions(frames):
        tasks=[]
        if readers:
            pool,request=readers
            barrier=Barrier(record["users"]+1,timeout=60)
            def reader(sync,n):
                sync.wait()
                for _ in range(n):
                    request("AQ1.A1")
            for i in range(record["users"]):
                tasks.append(pool.submit(reader,barrier,len(range(i,10,record["users"]))))
            barrier.wait()
        tx=source.commit(new)
        t=perf_counter()
        mark=tx["commit"]
        allowed[mark]=len(new["events"])
        data=source.read(incremental=True)
        transfer_ms=(perf_counter()-t)*1000
        engine.apply_updates(data,mark)
        with engine.pin():
            if engine.get_watermark()!=mark:
                raise ValueError("Stale watermark")
            count=engine.execute_query("AQ1.A1",{})
            if count!=[dict(events=len(new["events"]))]:
                raise ValueError("Stale cardinality")
            available=now()
            lag=(perf_counter()-t)*1000
            stored={k:engine.read_table(k) for k in ("events","articles","links")}
            for name,table in stored.items():
                key="event_id" if name=="events" else "article_key"
                if not new[name].sort(key).equals(table.sort(key)):
                    raise ValueError("Update mismatch: "+action)
            result=dict(action=action,**v2.summarize(stored))
            results.append(result)
            record["updates"].append(dict(**tx,action=action,available=available,sync_ms=lag,
                strategy="incremental_transfer_full_generation",incremental_refresh_ms=None,
                transfer_ms=transfer_ms,transfer_bytes=source.transfer_bytes,
                stale_window_upper_ms=lag,
                watermark_age_ms=(datetime.now(timezone.utc)-datetime.fromisoformat(mark)).total_seconds()*1000))
        for task in tasks:
            task.result()
    t=perf_counter()
    engine.refresh(source.read(),mark)
    record["full_refresh_ms"]=(perf_counter()-t)*1000
    if engine.get_watermark()!=mark or v2.summarize({k:engine.read_table(k) for k in stored})!={
            k:v for k,v in results[-1].items() if k!="action"}:
        raise ValueError("Full refresh mismatch")
    return results


def run_cell(engine,frames,record,source=None):
    ids=sequence(record)
    catalog=v2.catalog()
    write=record["scenario"]=="read_write"
    expected=targets(record["size"],frames,ids+(["AQ8"] if write else []))
    mark=record["watermark"]
    allowed={mark:len(frames["events"])}
    if source:
        record["initial_commit"]=source.commit(frames,full=True)
    if write:
        record["write_only_baseline"]=[dict(action=k,**source.commit(f)) for k,f in v2.transitions(frames)]
        source.reset()
        source.commit(frames,full=True)
    t=perf_counter()
    engine.prepare_dataset(source.read() if source else frames,mark)
    record["initial_load_ms"]=(perf_counter()-t)*1000
    if engine.get_watermark()!=mark:
        raise ValueError("Initial watermark mismatch")
    if record["scenario"] not in ("cold","catalog"):
        for q in sorted(set(ids)-{"AQ8"}):
            actual,_=query(engine,q,catalog[q]["params"],frames)
            if not compare(expected[q],actual):
                raise ValueError("Warm-up mismatch "+q)

    def request(q,pool=None):
        start=perf_counter()
        sample=dict(qid=q,ok=False,error=None,started=now())
        deadline=CONFIG["timeout_s"]*(14 if q=="AQ8" else 1)
        def abort():
            # Native calls cannot reliably be interrupted by cancelling a Python future.
            from .resume import atomic
            if "session" in record:
                path=session(record["session"])/record["run_key"]/(record["run_id"]+".timeout")
                atomic(path,dict(qid=q,timeout_s=deadline,run_key=record["run_key"]))
                os._exit(124)
        from threading import Timer
        timeout=Timer(deadline,abort)
        timeout.daemon=True
        timeout.start()
        try:
            if q=="AQ8":
                rows=updates(engine,source,frames,record,allowed,(pool,request) if pool else None)
                stamp=engine.get_watermark()
            else:
                rows,stamp=query(engine,q,catalog[q]["params"],frames)
            sample.update(ms=(perf_counter()-start)*1000,watermark=stamp,finished=now())
            if sample["ms"]>1000*deadline:
                raise TimeoutError(q)
            target=[dict(events=allowed[stamp])] if write and q=="AQ1.A1" else expected[q]
            if not compare(target,rows,ordered=q=="AQ8") or (not write and q!="AQ8" and stamp!=mark):
                raise ValueError("Incorrect output "+q)
            sample.update(ok=True,result_hash=digest(rows))
            if record["stage"]=="pilot" and q in NATIVE and q not in record["plans"]:
                record["plans"][q]=str(engine.explain(q))[:6000]
        except Exception as exc:
            sample.update(ok=False,error=type(exc).__name__,ms=(perf_counter()-start)*1000)
            raise
        finally:
            timeout.cancel()
            record["samples"].append(sample)

    start=perf_counter()
    try:
        if record["users"]==1:
            for q in ids:
                request(q)
        else:
            with ThreadPoolExecutor(max_workers=record["users"]) as pool:
                if write:
                    request("AQ8",pool)
                else:
                    list(pool.map(request,ids))
    finally:
        elapsed=perf_counter()-start
        samples=record["samples"]
        record["metrics"]=summary([s for s in samples if not write or s["qid"]!="AQ8"],elapsed,
                                  CONFIG["min_p99_samples"])
        if write:
            for update in record["updates"]:
                update["stale_responses"]=sum(1 for s in samples if s.get("qid")!="AQ8"
                    and update["commit"]<=s.get("started","")<update["available"]
                    and s.get("watermark","")<update["commit"])
        record["per_query"]={q:summary(list(group),elapsed,CONFIG["min_p99_samples"])
            for q,group in groupby(sorted(samples,key=lambda s:s["qid"]),key=lambda s:s["qid"])}
    record["storage"]=engine.measure_resources()
    tmp=Path(os.environ.get("PHASE6_TMP","data_artifacts/phase6/tmp"))
    record["storage"]["client_tmp_at_end_bytes"]=sum(p.stat().st_size for p in tmp.rglob("*") if p.is_file())
    if source:
        record["source_usage"]=source.usage()


def main():
    p=argparse.ArgumentParser()
    for key in ("session","stage","engine","cell","rep"):
        p.add_argument("--"+key,required=True)
    args=p.parse_args()
    if os.environ.get("PHASE6_BUDGET")!="1":
        raise SystemExit("Use the guarded launcher")
    folder=session(args.session)
    settings=json.loads((folder/"lock.json").read_bytes())
    cell=next(c for c in cells(args.stage,args.engine) if c["cell"]==args.cell)
    key=cell["cell"]+"-"+args.rep
    if done(folder,key):
        return
    if args.stage!="correctness":
        require(folder,[f"correctness-{args.engine}-00-1"])
    if args.stage in ("official","stress"):
        require(folder,[f"pilot-{args.engine}-00-1"])
        if json.loads((folder/"approved.json").read_bytes())["approval"]!=settings["approval"]:
            raise SystemExit("Review required")
    meta=datasets.manifest(cell["size"])
    rec=dict(**cell,session=args.session,rep=int(args.rep),run_key=key,run_id=uuid4().hex,timestamp=now(),
        git=json.loads((folder/"current.json").read_bytes())["git"],engine_config_hash=settings["config"][args.engine],
        hardware=settings["hardware"],dataset_id=meta["id"],dataset_checksum=meta["checksum"],
        watermark=meta["watermark"],samples=[],updates=[],plans={},status="FAIL",error=None,
        correctness=False,version="unknown",metrics={},resources={})
    meter=Monitor()
    engine=create(args.engine)
    source=None
    try:
        t=perf_counter()
        frames=datasets.load(cell["size"])
        rec["prepare_ms"]=(perf_counter()-t)*1000
        with meter:
            t=perf_counter()
            engine.initialize()
            rec["version"]=engine.version
            if cell["scope"]=="e2e":
                source=Source()
            rec["initialize_ms"]=(perf_counter()-t)*1000
            run_cell(engine,frames,rec,source)
        rec.update(status="PASS",correctness=True)
    except Exception as exc:
        rec.update(error=type(exc).__name__,status="FAIL")
        raise
    finally:
        rec["resources"]=meter.result
        try:
            engine.cleanup()
            if source:
                source.close()
        except Exception:
            rec.update(status="FAIL",error="CleanupError")
            raise
        finally:
            finish(folder,key,rec)


if __name__=="__main__":
    main()
