"""Verify the complete W1 factorial experiment and compare matched repetitions."""
import argparse
from itertools import product
import json
from pathlib import Path
from statistics import median
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/"benchmark/roles"), str(ROOT/"src")]
from broker_report import observations, paired, resource_window
from broker_timing import metrics, quantiles
from checked_trial import load_checked
from experiment import current, digest
from interaction import QUEUE, schedule, plan


def verified(path, expected):
    if digest(path) != expected:
        raise ValueError(f"Changed evidence: {path.name}")
    return json.loads(path.read_bytes())


def measure(home, row, limit):
    timing = verified(home/"journal_timing.json",row["journal_timing_sha256"])
    seen = verified(home/"message_visibility.json",row["visibility_sha256"])
    journal = metrics(**timing)
    if (journal!=row["journal_metrics"] or len(seen)!=1000 or timing["rate"]!=5
            or [x["sent"] for x in seen]!=timing["sent"] or len({x["article_key"] for x in seen})!=1000):
        raise ValueError("Missing, duplicate or inconsistent live measurements")
    ends = [0]+[end for end, _ in timing["batches"]]
    sizes = [b-a for a,b in zip(ends,ends[1:])]
    if (ends[-1]!=1000 or not 0<min(sizes)<=max(sizes)<=limit
            or max(sizes)!=row["max_batch"] or sizes.count(limit)!=row["batches_at_cap"]):
        raise ValueError("Missing offsets or batch size mismatch")
    durations = [x["ready"]-x["sent"] for x in seen]
    return dict(journal=journal, batch=quantiles(sizes), at_limit=sizes.count(limit),
                visible=quantiles(durations), above_60s=sum(t>60 for t in durations),
                scheduled=quantiles(x["ready"]-timing["start"]-i/5 for i,x in enumerate(seen)))


def summarize(groups):
    cells = list(product(("polars","spark"),("kafka","redis512"),(16,512)))
    if set(groups)!=set(cells) or any([r["rep"] for r in runs]!=[1,2,3,4,5] for runs in groups.values()):
        raise ValueError("Expected five complete rounds with eight cells")
    summary, comparisons = {}, {}
    for cell, rows in groups.items():
        key = "_".join(map(str,cell))
        summary[key] = dict(visible_p95_s=median(r["visible"]["p95"] for r in rows),
                            journal_p95_s=median(r["journal"]["send_to_journal_s"]["p95"] for r in rows),
                            max_batch=max(r["batch"]["max"] for r in rows),
                            batches_at_limit=sum(r["at_limit"] for r in rows),
                            above_60s=sum(r["above_60s"] for r in rows),
                            trials=rows)
        for i, reference in enumerate(("polars","kafka",512)):
            if cell[i]==reference:
                continue
            other = cell[:i]+(reference,)+cell[i+1:]
            baseline = groups[other]
            comparisons[key+"_vs_"+"_".join(map(str,other))] = paired(
                [a["visible"]["p95"]-b["visible"]["p95"] for a,b in zip(rows,baseline)])
    # Difference of differences within each round, holding the third factor fixed.
    interactions = {}
    for axis, levels in enumerate((("polars","spark"),("kafka","redis512"),(16,512))):
        for level in levels:
            a,b,c,d = [groups[cell] for cell in cells if cell[axis]==level]
            interactions[str(level)] = paired([w["visible"]["p95"]-x["visible"]["p95"]
                                               -y["visible"]["p95"]+z["visible"]["p95"]
                                               for w,x,y,z in zip(a,b,c,d)])
    return dict(groups=summary, paired_p95_delta_s=comparisons, interactions_s=interactions,
                axes=[["polars","spark"],["kafka","redis512"],[16,512]],
                formula="Hold named level fixed. Remaining axes in listed order. p00-p01-p10+p11.")


def audit(exp):
    state = json.loads((exp/(QUEUE+".json")).read_bytes())
    spec = verified(exp/(QUEUE+"_plan.json"), state["plan_sha256"])
    if (state["phase"]!="gate_queue_complete_remaining_plan_pending" or spec!=plan()
            or set(state["steps"])!={j["name"] for j in spec["jobs"]}):
        raise ValueError("Incomplete or changed experiment")
    samples = observations(exp, state)
    old = state
    while "prior_attempt" in old:
        old = json.loads(Path(old["prior_attempt"]).read_bytes())
        samples = observations(exp,old)+samples
    groups, identities, seen = {}, [], set()
    for name, processor, broker, cap, rep in schedule():
        def proof(suffix):
            step = state["steps"][name+suffix]
            if step["status"]!="passed":
                raise ValueError("Missing gate")
            return Path(step["evidence"]["path"]), step["evidence"]["sha256"]
        start,stop = [verified(*proof(k)) for k in ("_start","_stop")]
        if start["identity"]!=stop["identity"] or start["trial"]!=name or stop["trial"]!=name:
            raise ValueError("Broker identity changed")
        path, checksum = proof("")
        home = path.parent
        check, check_hash = proof("_check")
        if (home.parent!=exp/"runs" or check.parent!=home or digest(check)!=check_hash
                or digest(path)!=checksum or home.name in seen):
            raise ValueError("Invalid or reused trial")
        seen.add(home.name)
        row = load_checked(home,state["source_sha256"])
        if ((row["cell"],row["processor"],row["candidate"],row["batch_limit"],row["repetition"])
                !=(name,processor,broker,cap,rep) or row["broker_committed"]!=1000):
            raise ValueError("Mismatched configuration")
        identities.append([row[k] for k in ("wire_sha256","dataset_sha256","auxiliary_manifest_sha256")]
                          + [row["correctness"]["counts"]])
        sample = measure(home,row,cap)
        usage = resource_window(samples,start["identity"]["container"],row["primary_wall_window"])
        groups.setdefault((processor,broker,cap),[]).append(dict(
            rep=rep, trial=home.name, proof=checksum, validation=check_hash,
            broker_resources=usage, worker_cpu_s=row["container_cpu_seconds"],
            worker_peak_bytes=row["worker_peak_bytes"], processor_setup_s=row["processor_startup_seconds"],
            duration_s=row["duration_s"], throughput=row["throughput"], drain_s=row["after_enqueue_s"],
            **sample))
    if any(x!=identities[0] for x in identities):
        raise ValueError("Different input bytes or Gold counts")
    return dict(status="passed", trials=len(seen), core=state["source_sha256"], shared=identities[0],
                scope="W1 live; publication visibility, no browser. Processor startup reported separately. "
                      "Broker CPU sampled within the worker measurement window.", **summarize(groups))


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    payload = json.dumps(audit(current(args.experiment).resolve()),indent=2,allow_nan=False)
    with args.output.open("x",encoding="utf8") as handle:
        handle.write(payload)
