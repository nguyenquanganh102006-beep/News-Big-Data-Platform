"""Audit paced P6 journal receipts against a completed sequential reference."""
import json
import math
from pathlib import Path
import sys

from broker_timing import quantiles
from experiment import current, digest


def check_clock(clock, total, n):
    sent = clock["sent_s"]
    start, consumed = clock["start_s"], clock["history_consumed_s"]
    if (clock["rate"] != 5 or len(sent) != n or not n or
            not all(math.isfinite(x) for x in [start, consumed, *sent]) or
            sent != sorted(sent) or not start <= sent[0] <= consumed):
        raise ValueError("Invalid W1 arrival schedule")
    lag = [t-start-i/5 for i,t in enumerate(sent)]
    overlap = sum(t <= consumed for t in sent)
    if min(lag) < -0.001 or clock["sends_during_history"] != overlap:
        raise ValueError("Early send or incorrect W3 overlap")
    times = []
    previous = consumed
    boundary = total - n
    for end, at in clock["journal_receipts"]:
        if (type(end) is not int or not boundary+len(times) < end <= total
                or not math.isfinite(at) or at < previous or at < sent[end-boundary-1]):
            raise ValueError("Invalid journal receipt")
        times.extend([at]*(end-boundary-len(times)))
        previous = at
    if len(times) != n:
        raise ValueError("Incomplete journal receipts")
    stats = dict(send_to_journal_s=quantiles(t-s for t,s in zip(times,sent)),
                 schedule_lag_s=quantiles(max(0,x) for x in lag))
    if any(clock[k] != v for k,v in stats.items()):
        raise ValueError("Journal statistics disagree with receipts")
    return dict(**stats, sends_during_history=overlap, drain_s=times[-1]-sent[-1],
                journal_batches=len(clock["journal_receipts"]))


def load_trial(exp, queue, paced):
    state = json.loads((exp/(queue+".json")).read_bytes())
    proof = state["steps"]["replay_ledger"]
    path = Path(proof["evidence"]["path"]).resolve()
    if (state["phase"] != "gate_queue_complete_remaining_plan_pending" or proof["status"] != "passed"
            or digest(exp/(queue+"_plan.json")) != state["plan_sha256"]
            or path.parent.parent != exp/"replay_checks" or path.name != "ledger_validation.json"
            or digest(path) != proof["evidence"]["sha256"]):
        raise ValueError("Unverified replay queue")
    result = json.loads(path.read_bytes())
    audit = path.parent/"input_audit.json"
    if (result["trial_id"] != path.parent.name or result["status"] != "passed"
            or result.get("paced", False) is not paced or result["core_sha256"] != state["source_sha256"]
            or digest(audit) != result["audit_sha256"] or result["ranking_eligible"] is not False
            or not all(result[k] is True for k in ("facts_equal", "business_source_unchanged",
                                                   "production_pointer_unchanged"))):
        raise ValueError("Invalid journal evidence")
    return result, json.loads(audit.read_bytes()), proof["evidence"]["sha256"]


def compare(exp, baseline, paced):
    reference, audit, ref_hash = load_trial(exp, baseline, False)
    actual, other, test_hash = load_trial(exp, paced, True)
    if (audit != other or reference["core_sha256"] != actual["core_sha256"]
            or not audit["exact_raw_match"] or audit["live_rows"] != 1000
            or audit["original_history_rows"] != 238106):
        raise ValueError("W3/W1 input or business logic changed")
    profiles = {}
    for name, status in (("overlap", "unchanged"), ("holdout", "inserted")):
        a, b = reference["profiles"][name], actual["profiles"][name]
        total = audit["profiles"][name]["messages"]
        if (any(a[k] != b[k] for k in ("wire_sha256", "facts_sha256", "revision", "statuses", "counts"))
                or b["statuses"] != {status: 1000} or b["counts"] != dict(
                    messages=total, articles=audit["valid_final_keys"], quarantined=238)
                or b["facts_sha256"] != actual["profiles"]["overlap"]["facts_sha256"]):
            raise ValueError("Paced replay diverged from sequential journal")
        profiles[name] = dict(counts=b["counts"], statuses=b["statuses"], wire_sha256=b["wire_sha256"],
                              facts_sha256=b["facts_sha256"], **check_clock(b["traffic"], total, 1000))
    return dict(status="passed", ranking_eligible=False, core_sha256=actual["core_sha256"],
                scope="P6 journal receipts only. No serving latency or Gold comparison.",
                reference_sha256=ref_hash, paced_sha256=test_hash, profiles=profiles,
                reference_trial=reference["trial_id"], paced_trial=actual["trial_id"])


if __name__ == "__main__":
    exp = current(sys.argv[1]).resolve()
    report = compare(exp, sys.argv[2], sys.argv[3])
    with (exp/(sys.argv[3]+"_comparison.json")).open("x", encoding="utf8") as out:
        json.dump(report, out, indent=2)
