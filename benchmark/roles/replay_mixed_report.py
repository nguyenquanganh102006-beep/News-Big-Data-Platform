"""Verify all six W3/W1 profiles before comparing dashboard latency."""
from collections import Counter
import gzip
import json
from pathlib import Path
import re
import sys

from experiment import current, digest
from replay_clock import summarize
from replay_comparison import load_trial
from replay_serving import signature


def validate_answer(answer, receipt):
    counts = {name:len(answer[name]) for name in ("articles","events","links","reviews")}
    if signature(answer) != receipt["answer_sha256"] or counts != receipt["counts"]:
        raise ValueError("Retained Gold evidence changed")
    articles = [r[0] for r in answer["articles"]]
    decisions = [r[0] for r in answer["links"]+answer["reviews"]]
    anchors = {r[0]:r[-1] for r in answer["events"]}
    sizes = Counter(r[1] for r in answer["links"])
    if (len(set(articles)) != len(articles) or sorted(decisions) != sorted(articles)
            or len(anchors) != counts["events"] or dict(sizes) != anchors):
        raise ValueError("Missing or duplicate Gold assignment")
    own_links = {a for a,b,_ in answer["links"] if a == b}
    if own_links != set(anchors):
        raise ValueError("Event anchor is not linked to its event")


def verify_timing(record, total, new):
    rows = record["publications"]
    history = total-1000
    expected = [total] if record["strategy"]=="batch" else [history,history+512,total]
    if ([r["end"] for r in rows] != expected or record["driver"]["cuts"] != expected
            or len({r["id"] for r in rows}) != len(rows)):
        raise ValueError("Incomplete or repeated generation")
    timing = record["timing"]
    sent = timing["sent_s"]
    start, consumed = record["start_s"], record["history_consumed_s"]
    metrics = summarize(history,1000,start,sent,rows,5,new)
    overlap = sum(t <= consumed for t in sent)
    if (not overlap or overlap != timing["sends_during_history_input"]
            or any(metrics[k] != timing[k] for k in metrics)):
        raise ValueError("Inconsistent W1 timing")
    last = consumed
    for i,row in enumerate(rows):
        if (not last <= row["project_start_s"] <= row["read_s"]
                or row["reused"] != bool(i and not new)
                or (row["end"]>history and sent[row["end"]-history-1]>row["project_start_s"])):
            raise ValueError("Invalid serving chronology or revision")
        last = row["read_s"]
    if record["strategy"]=="lambda":
        speed = record["driver"]["speed"]
        if ([c["end"] for c in speed["cuts"]] != expected[1:] or speed["start_s"] > consumed
                or any(c["committed_s"] > r["project_start_s"] for c,r in zip(speed["cuts"], rows[1:]))):
            raise ValueError("Missing concurrent speed evidence")
    return metrics


def compare(exp, queue):
    state = json.loads((exp/(queue+".json")).read_bytes())
    if (state["phase"] != "gate_queue_complete_remaining_plan_pending"
            or digest(exp/(queue+"_plan.json")) != state["plan_sha256"] or len(state["steps"]) != 6):
        raise ValueError("Incomplete mixed cohort")
    ref, audit, ref_sha = load_trial(exp,"p6_replay_ledger_v7",False)
    results, prefixes = {}, {}
    for profile in ("holdout","overlap"):
        expected = ref["profiles"][profile]
        total = expected["counts"]["messages"]
        new = audit["profiles"][profile]["new_keys"]
        for strategy in ("batch","kappa","lambda"):
            name = "mixed_"+strategy+"_"+profile
            job = state["steps"][name]
            path = Path(job["evidence"]["path"]).resolve()
            if (job["status"] != "passed" or path.parent.parent != exp/"replay_checks"
                    or path.name != "mixed_validation.json" or digest(path) != job["evidence"]["sha256"]):
                raise ValueError("Unverified mixed trial")
            r = json.loads(path.read_bytes())
            input_path = path.parent/"input_audit.json"
            if (r["trial_id"] != path.parent.name or r["status"] != "passed"
                    or (r["strategy"],r["profile"]) != (strategy,profile)
                    or r["core_sha256"] != ref["core_sha256"] or r["radius_hours"] != 48
                    or digest(input_path) != r["audit_sha256"] or json.loads(input_path.read_bytes()) != audit
                    or not r["production_pointer_unchanged"] or not r["business_source_unchanged"]
                    or any(r["facts"][k] != expected[k] for k in ("counts","statuses","revision","facts_sha256"))):
                raise ValueError("Mixed trial differs from reference journal")
            metrics = verify_timing(r,total,new)
            for item in r["publications"]:
                key = item["answer_sha256"]
                if not re.fullmatch("[0-9a-f]{64}",key):
                    raise ValueError("Invalid answer digest")
                with gzip.open(path.parent/(key+".json.gz"),"rt",encoding="utf8") as f:
                    answer = json.load(f)
                validate_answer(answer,item)
                # Every overlap cut already contains all valid W3 keys.
                prefix = 1000 if not new else item["new_live_keys"]
                identity = (item["keys_sha256"],key)
                if prefixes.setdefault(prefix,identity) != identity:
                    raise ValueError(f"Gold or article identity mismatch at prefix {prefix} in {name}")
            results[name] = dict(trial_id=r["trial_id"], proof=job["evidence"]["sha256"],
                                 counts=r["publications"][-1]["counts"], metrics=metrics,
                                 memory_peak_bytes=r["memory_peak_bytes"], container_cpu_s=r["container_cpu_s"])
    return dict(status="passed",ranking_eligible=False,core_sha256=ref["core_sha256"],
                sequential_sha256=ref_sha, trials=results, equivalent_prefixes=prefixes,
                scope="One functional run per strategy/profile. Dashboard data loader, no browser.")


if __name__ == "__main__":
    exp = current(sys.argv[1]).resolve()
    result = compare(exp,sys.argv[2])
    with (exp/(sys.argv[2]+"_comparison.json")).open("x", encoding="utf8") as f:
        json.dump(result,f,indent=2)
