"""P4 single-node evidence screen. Never promotes a production broker."""
import json
import math
from pathlib import Path
from statistics import median
import sys

from broker_report import paired, report
from experiment import current, core_fingerprint

CONFIG = {"regular":1, "bulk10":1, "bulk50":3, "pressure":1}
CONTROLS = {"bulk10":8, "bulk50":4}


def comparison(base, candidate, higher=False):
    if len(base)!=5 or len(candidate)!=5 or any(not math.isfinite(v) or v<=0 for v in base+candidate):
        raise ValueError("Five positive pairs required")
    sign = 1 if higher else -1
    changes = [sign*100*(b-a)/a for a,b in zip(base,candidate)]
    delta = paired(changes)
    gain = sign*100*(median(candidate)-median(base))/median(base)
    return dict(kafka_median=median(base), redis_median=median(candidate),
                kafka_range=[min(base),max(base)], redis_range=[min(candidate),max(candidate)],
                median_gain_pct=gain, paired_gain_pct=delta, meets_15pct=gain>=15,
                clear_paired_gain=delta["bootstrap_95"][0]>0, regression_over_10pct=gain < -10)


def screen(evidence):
    profile = evidence["profile"]
    live = profile in ("regular","pressure")
    control = evidence.get("producer_control")
    if profile not in CONFIG or (control is not None and (live or control!="bulk-128-outstanding-v1")):
        raise ValueError("Unexpected workload or producer control")
    rows = evidence["trials"]
    timeout = evidence.get("legacy_timeout")
    if timeout is not None:
        from pressure_timeout import validate_backlog
        if (profile!="pressure" or timeout["outcome"]!="timed_out" or timeout["limit_s"]!=3600
                or timeout["ranking_eligible"] is not False or not timeout["stopped"]):
            raise ValueError("Invalid excluded trial")
        validate_backlog(timeout["counts"])
    separate = evidence.get("separate_control")
    if separate is not None and (profile!="pressure" or separate["outcome"]!="user_pause"
            or separate["ranking_eligible"] is not False or separate["end"]!=10000
            or not 0<separate["ack"]<10000 or timeout is not None):
        raise ValueError("Unexpected legacy interruption")
    if set(rows) != ({"kafka","redis512"} if control or timeout or separate else {"kafka","redis512","redis1"}):
        raise ValueError("Incomplete broker coverage")
    ids = [r["trial"] for group in rows.values() for r in group]
    if len(ids)!=len(set(ids)):
        raise ValueError("Repeated trial")
    for group in rows.values():
        if [r["repetition"] for r in group]!=[1,2,3,4,5]:
            raise ValueError("Incomplete pairing")
    keys = (["send_to_journal_s","scheduled_to_journal_s","dashboard_s","scheduled_to_dashboard_s"]
            if live else ["enqueue_s","journal_drain_s","post_journal_s","drain_s","replay_s","throughput"])
    metrics = {}
    for key in keys+["duration_s","worker_cpu_s","worker_peak_bytes","broker.cpu_s","broker.peak_working_bytes"]:
        def series(backend):
            values = []
            for row in rows[backend]:
                value = row
                for part in key.split("."):
                    value = value[part]
                values.append(value["p95"] if isinstance(value,dict) else value)
            return values
        metrics[key] = comparison(series("kafka"),series("redis512"),higher=key=="throughput")
    return dict(profile=profile,control=control,metrics=metrics,trial_ids=ids,legacy_timeout=timeout,
                separate_control=separate,
                plan_sha256=evidence["plan_sha256"],common=evidence["common"])


def compose(evidence):
    seen = set()
    cohorts = {}
    for item in evidence:
        entry = screen(item)
        key = entry["profile"]+("_128" if entry["control"] else "")
        if key in cohorts or seen.intersection(entry["trial_ids"]):
            raise ValueError("Repeated cohort or trial")
        cohorts[key] = entry
        seen.update(entry["trial_ids"])
    for key in CONTROLS:
        if key+"_128" in cohorts and (key not in cohorts or cohorts[key]["common"]!=cohorts[key+"_128"]["common"]):
            raise ValueError("Bulk control differs in input, processor or output")
    primary = cohorts["regular"]["metrics"]["send_to_journal_s"]
    return dict(status="passed", ranking_eligible=False, trials=len(seen), cohorts=cohorts,
                regular_primary_pass=primary["meets_15pct"] and primary["clear_paired_gain"],
                scope="Single-node diagnostics only. Positive gain favors Redis512 vs Kafka. "
                      "Independent medians and paired resamples may differ. Redis1 is a separate legacy control. "
                      "Separate producer cohorts are not randomized pairs. No HA or production decision.")


def collect(exp, profiles, pressure_version=1):
    if not __debug__:
        raise RuntimeError("Report verification requires assertions")
    evidence = []
    for key in profiles:
        for v in [pressure_version if key=="pressure" else CONFIG[key]]+([CONTROLS[key]] if key in CONTROLS else []):
            queue = f"p4_{key}_n5_v{v}"
            state = json.loads((exp/(queue+".json")).read_bytes())
            if state["source_sha256"]!=core_fingerprint():
                raise ValueError("Business core differs")
            result = report(exp, queue, key)
            for backend, group in result["trials"].items():
                for trial in group:
                    raw = json.loads((exp/"runs"/trial["trial"]/"result.json").read_bytes())
                    if raw["batch_limit"]!=(1 if backend=="redis1" else 512):
                        raise ValueError("Incorrect batch policy")
            evidence.append(result)
    return compose(evidence)


if __name__=="__main__":
    version = {"--pressure-v2":2, "--pressure-v3":3}.get(sys.argv[3],1) if len(sys.argv)==4 else 1
    value = collect(current(sys.argv[1]).resolve(),list(CONFIG) if version!=1 else sys.argv[3:] or list(CONFIG),
                    pressure_version=version)
    with Path(sys.argv[2]).open("x",encoding="utf8") as handle:
        json.dump(value,handle,indent=2,allow_nan=False)
