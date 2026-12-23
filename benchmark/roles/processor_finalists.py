"""Cross-check the two W1/W2 campaigns without pooling their Polars baselines."""
from collections import defaultdict
import json
from pathlib import Path
from statistics import median
import sys

from checked_trial import load_checked
from experiment import current, digest
from live_comparison_summary import percentile

ROOT = Path(__file__).resolve().parents[2]


def reconcile_matching_inputs(exp, trial):
    import duckdb
    import polars as pl
    from matching_isolated import inputs
    folder = exp/"runs"/trial
    core = json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]
    run = load_checked(folder,core)
    if run["input_rows"]!=238106 or not run["manual_review_overrides"]:
        raise ValueError("Expected a reviewed W3 rebuild")
    eligible, reference = inputs(exp)
    w4 = set(eligible["article_key"])
    frozen = pl.scan_parquet(exp/"datasets/reference_catalog.parquet")
    rebuilt = pl.scan_parquet(folder/"silver/catalog.parquet")
    def qualifying(frame):
        return set(frame.filter((pl.col("accident_label")=="accident") & ~pl.col("is_duplicate"))
                   .select("article_key").collect()["article_key"])
    if qualifying(frozen)!=w4:
        raise ValueError("Frozen W4 selection differs from snapshot")
    w3 = qualifying(rebuilt)
    for mode,prefix in (("canonical","canonical"),("provisional","provisional")):
        with duckdb.connect(str(folder/(mode+".duckdb")),read_only=True) as db:
            if {k for k, in db.execute(f"SELECT article_key FROM {prefix}_articles").fetchall()}!=w3:
                raise ValueError("W3 Gold differs from Silver")
    changed = sorted(w3^w4)
    def index(frame,extra):
        return {r["article_key"]:r for r in frame.filter(pl.col("article_key").is_in(changed))
                .select("article_key","accident_label","is_duplicate",*extra).collect().to_dicts()}
    before = index(frozen,[])
    after = index(rebuilt,["review_override_applied","duplicate_of_article_key"])
    if sorted(before)!=changed or sorted(after)!=changed:
        raise ValueError("Missing input row in matching delta")
    return dict(trial_id=trial,source_sha256=core,w4_reference_sha256=reference,
                w3_result_sha256=digest(folder/"result.json"),w4_total=len(w4),w3_total=len(w3),
                common=len(w3&w4),w3_only=len(w3-w4),w4_only=len(w4-w3),
                differences=[dict(snapshot=before[k],rebuild=after[k]) for k in changed])
SOURCES = {
    "original_live":"summaries/20261218T184034128713Z/live_comparison_summary.json",
    "sdk_live":"summaries/20261219T030937907799Z/live_comparison_summary.json",
    "original_bulk":"summaries/20261202T121543975726Z/bulk_summary.json",
    "sdk10":"p1_sdk_w2_10000_n5_20261219.json",
    "sdk50":"p1_sdk_w2_50000_n5_20261219.json",
}


def describe(samples):
    if sorted(samples)!=[1,2,3,4,5]:
        raise ValueError("Expected all five repetitions")
    values = [samples[i] for i in range(1,6)]
    return dict(median=median(values),minimum=min(values),maximum=max(values),values_s=values)


def screen(exp):
    paths = {k:(exp if "/" in v else ROOT/"benchmark/results")/v for k,v in SOURCES.items()}
    sources = {k:json.loads(v.read_bytes()) for k,v in paths.items()}
    core = json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]
    protocol = exp/"comparison_protocol_v1.json"
    protocol_hash = digest(protocol)
    target = json.loads(protocol.read_bytes())["latency_gate"]["target_seconds"]
    reference = {}
    evidence = {}
    samples = defaultdict(dict)

    def add(campaign,engine,metric,trial,expected,metadata):
        home = exp/"runs"/trial
        if home.resolve().parent!=exp/"runs" or trial in evidence:
            raise ValueError("Invalid or repeated trial")
        r = load_checked(home,core)
        live = metric.startswith("live")
        n = 1000 if live else int(metric[5:])
        if (r["trial_id"]!=trial or r["comparison_protocol_sha256"]!=protocol_hash
                or r["input_rows"]!=n or r["kafka_committed"]!=n
                or r["processor" if live else "candidate"]!=engine
                or not r["correctness"]["keys_preserved"] or not r["correctness"]["unique_assignments"]):
            raise ValueError("Unmatched trial: "+trial)
        identity = [r["workload"],r["dataset_sha256"],r["auxiliary_manifest_sha256"],r["correctness"]["counts"]]
        if reference.setdefault(n,identity)!=identity:
            raise ValueError("Workload, dependencies or output changed: "+trial)
        proof = dict(result=digest(home/"result.json"),checks=digest(home/"worker_validation.json"))
        if metadata:
            if (proof["result"]!=metadata["result_sha256"] or
                    proof["checks"]!=metadata["post_validation_sha256" if live else "validation_sha256"]):
                raise ValueError("Trial changed since campaign: "+trial)
        if live:
            path = home/"message_visibility.json"
            rows = json.loads(path.read_bytes())
            if (r["rate"]!=5 or metric!="live_"+r["cache_profile"] or len(rows)!=n
                    or len({item["article_key"] for item in rows})!=n
                    or digest(path)!=metadata["visibility_sha256"]
                    or digest(home/"publications.json")!=metadata["publications_sha256"]):
                raise ValueError("Unverified visibility samples: "+trial)
            values = [item["ready"]-item["sent"] for item in rows]
            value = percentile(values,.95)
            if value!=r["live_latency_p95_s"]:
                raise ValueError("Visibility mismatch: "+trial)
        else:
            if not r["replay_unchanged"] or r["cache_profile"]!="cold":
                raise ValueError("Invalid replay: "+trial)
            value = r["end_to_end_including_engine_setup_s"]
        group = samples[campaign,engine,metric]
        if value!=expected or r["repetition"] in group:
            raise ValueError("Duplicate or contradictory evidence: "+trial)
        group[r["repetition"]] = value
        evidence[trial] = dict(**proof,campaign=campaign,engine=engine,metric=metric,repetition=r["repetition"])

    for campaign in ("original","sdk"):
        live = sources[campaign+"_live"]
        if live["queue_phase"]!="gate_queue_complete_remaining_plan_pending":
            raise ValueError("Incomplete live campaign")
        for g in live["groups"]:
            for engine,series in g["candidates"].items():
                for row in series["trials"]:
                    add(campaign,engine,"live_"+g["cohort"]["cache"],row["trial"],row["p95_seconds"],row)
    for g in sources["original_bulk"]["groups"]:
        for engine,series in g["candidates"].items():
            for trial,wall in zip(series["trials"],series["metrics"]["wall"]["values"],strict=True):
                n = json.loads((exp/"runs"/trial/"result.json").read_bytes())["input_rows"]
                add("original",engine,"bulk_"+str(n),trial,wall,None)
    for k in ("sdk10","sdk50"):
        for row in sources[k]["trials"]:
            add("sdk",row["engine"],"bulk_"+str(sources[k]["size"]),row["trial"],row["wall_s"],row)
    series = {}
    for (campaign,engine,metric),group in sorted(samples.items()):
        values = describe(group)
        base = describe(samples[campaign,"polars",metric])
        values["ratio_to_local_polars"] = values["median"]/base["median"]
        if metric.startswith("live"):
            values["failed_p95_trials"] = sum(v>target for v in group.values())
        series.setdefault(campaign,{}).setdefault(engine,{})[metric] = values
    if len(evidence)!=150:
        raise ValueError("Missing processor trial")
    return dict(core_sha256=core,protocol_sha256=protocol_hash,source_hashes={k:digest(p) for k,p in paths.items()},
                series=series,inputs=reference,trial_count=len(evidence),evidence=evidence,
                target_s=target,ranking_eligible=False,
                scope="W3 screening only. Distinct campaign baselines. Hadoop bulk only. No deployment decision.")


if __name__=="__main__":
    report = screen(current(sys.argv[1]).resolve())
    with Path(sys.argv[2]).open("x",encoding="utf8") as output:
        json.dump(report,output,indent=2)
