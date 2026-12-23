"""Verify the raw timing series and derive paired P4 statistics."""
import argparse
from datetime import datetime
from itertools import product
import json
import math
import re
from pathlib import Path
from statistics import median

from broker_series import schedule, WORKLOADS, FILES
from broker_timing import metrics, quantiles
from checked_trial import load_checked
from experiment import current, digest


def paired(differences):
    if len(differences) != 5:
        raise ValueError("Expected all five paired trials")
    # Enumerate every ordered resample for n=5 instead of Monte Carlo draws.
    samples = sorted(median(values) for values in product(differences, repeat=5))
    return dict(median=median(differences), pairs=differences,
                bootstrap_95=[samples[int(.025*len(samples))], samples[int(.975*len(samples))]])


def bulk_phases(result, timing):
    """W2 is sequential. Isolate enqueue, journal drain and the remainder of A2."""
    elapsed, enqueue = result["duration_s"], result["enqueue_s"]
    last_send = timing["sent"][-1] - timing["start"]
    first_commit = timing["batches"][0][1] - timing["start"]
    last_commit = timing["batches"][-1][1] - timing["start"]
    if not 0 <= last_send <= enqueue <= first_commit <= last_commit <= elapsed:
        raise ValueError("Expected sequential W2 timing")
    if not math.isclose(result["after_enqueue_s"], elapsed-enqueue, abs_tol=1e-8):
        raise ValueError("Inconsistent W2 drain time")
    if not math.isclose(result["throughput"], len(timing["sent"])/elapsed):
        raise ValueError("Inconsistent W2 throughput")
    return dict(enqueue_s=enqueue, journal_drain_s=last_commit-enqueue,
                post_journal_s=elapsed-last_commit, replay_s=result["replay_s"])


def bulk_comparison(results):
    comparisons = {}
    for key in ("throughput", "duration_s", "enqueue_s", "drain_s", "journal_drain_s",
                "post_journal_s", "replay_s"):
        values = {}
        for backend, trials in results.items():
            if [trial["repetition"] for trial in trials] != [1, 2, 3, 4, 5]:
                raise ValueError("Mismatched W2 pairs")
            values[backend] = [trial[key] for trial in trials]
        comparisons[key] = dict(
            by_backend={k: dict(median=median(v), minimum=min(v), maximum=max(v)) for k,v in values.items()},
            redis_minus_kafka={k: paired([x-y for x,y in zip(values[k], values["kafka"])])
                               for k in values if k != "kafka"})
    return comparisons


def observations(exp, state):
    candidates = []
    for path in (exp / "resource_observations").glob("*/observation.json"):
        meta = json.loads(path.read_bytes())
        if (meta["owner"], meta["owner_creation"]) == (state["pid"], state["pid_creation"]):
            candidates.append(path)
    if len(candidates) != 1:
        raise ValueError("Missing or ambiguous observer for series")
    with candidates[0].with_name("samples.jsonl").open(encoding="utf8") as stream:
        return [json.loads(line)["containers"] for line in stream]


def resource_window(samples, server, window):
    selected = []
    for sample in samples:
        for r in sample:
            if r["container_id"] != server:
                continue
            iso = re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"), r["engine_read"])
            stamp = datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
            if window["started_unix"] <= stamp <= window["finished_unix"]:
                selected.append((stamp, r))
    if len(selected) < 2:
        raise ValueError("Broker not sampled inside measurement window")
    t0, first = selected[0]
    t1, last = selected[-1]
    def network(row, field):
        return sum(iface[field] for iface in row["networks"].values())
    counters = {k: network(last, k)-network(first, k) for k in ("rx_bytes", "tx_bytes")}
    cpu = (last["cpu_total_ns"]-first["cpu_total_ns"])/1e9
    if t1 <= t0 or min(cpu, *counters.values()) < 0:
        raise ValueError("Broker restarted inside sampled window")
    return dict(cpu_s=cpu, peak_working_bytes=max(s["memory_working_set_bytes"] for _, s in selected),
                samples=len(selected), sampled_s=t1-t0, **counters)


def report(exp, queue, workload):
    mode, dataset, rows, rate = WORKLOADS[workload]
    state = json.loads((exp / (queue + ".json")).read_bytes())
    plan_file = exp / (queue + "_plan.json")
    assert digest(plan_file) == state["plan_sha256"]
    plan = json.loads(plan_file.read_bytes())
    assert state["phase"] == "gate_queue_complete_remaining_plan_pending"
    order = schedule()
    timeout = None
    if "separate_control" in plan:
        from pressure_timeout import paired_plan
        if workload!="pressure" or queue!="p4_pressure_n5_v3" or plan!=paired_plan(exp):
            raise ValueError("Unexpected paired pressure plan")
        order = [(rep, backend) for rep, backend in order if backend!="redis1"]
    if "legacy_timeout_sha256" in plan:
        from pressure_timeout import pressure_plan, RECEIPT
        if workload!="pressure" or queue!="p4_pressure_n5_v2" or plan!=pressure_plan(exp):
            raise ValueError("Unverified pressure cohort")
        timeout = json.loads((exp/RECEIPT).read_bytes())
        order = [(rep, backend) for rep, backend in order if backend!="redis1"]
    if "producer_control" in plan:
        from pipeline_trial import CONTROL
        assert plan["producer_control"] == CONTROL and workload in ("bulk10", "bulk50")
        order = [(rep, backend) for rep, backend in order if backend != "redis1"]
    assert len(state["steps"]) == len(plan["jobs"]) == 4*len(order)
    refusals = []
    if "prior_attempt" in state:
        from broker_capacity_audit import controllers, retry_count
        owners, refusals = controllers(exp,queue,state,plan["jobs"])
        samples = [sample for owner in owners for sample in observations(exp,owner)]
    else:
        samples = observations(exp, state)
    shared, results = None, {}
    for index, (rep, backend) in enumerate(order):
        name = f"{workload}_{backend}_r{rep}"
        entries = {}
        for pos, suffix in enumerate(("_start", "", "_check", "_stop")):
            assert plan["jobs"][index*4+pos]["name"] == name+suffix
            job = state["steps"][name+suffix]
            retries = retry_count(name+suffix,refusals) if refusals else 0
            assert job["status"] == "passed" and len(job["attempts"]) == 1+retries
            path = Path(job["evidence"]["path"])
            assert path.resolve().is_relative_to(exp) and digest(path) == job["evidence"]["sha256"]
            entries[suffix] = path
        home = entries[""].parent
        assert home == entries["_check"].parent
        start, stop = [json.loads(entries[key].read_bytes()) for key in ("_start", "_stop")]
        assert start["container"] == stop["container"] and stop["trial_id"] == home.name
        r = load_checked(home, state["source_sha256"])
        assert r["candidate"] == backend and r["repetition"] == rep and r["series"]
        assert r["profile"] == "P4-"+mode and r["workload"] == dataset and r["rate"] == rate
        assert r["broker_committed"] == r["input_rows"] == rows
        assert all(r["harness_sha256"][f] == plan["hashes"][f] for f in FILES)
        assert r.get("producer_control") == plan.get("producer_control")
        if "producer_control" in plan:
            assert r["producer_window"] == 128
            assert r["producer_mode"] == ("kafka-futures" if backend == "kafka" else "redis-pipeline")
            for filename in ("pipeline_trial.py", "redis_pipeline_control.py"):
                assert r["harness_sha256"][filename] == plan["hashes"][filename]
        common = [r[k] for k in ("wire_sha256", "dataset_sha256", "auxiliary_manifest_sha256", "processor")]
        common.append(r["correctness"]["counts"])
        if shared is None:
            shared = common
        assert common == shared
        file = home / "journal_timing.json"
        assert digest(file) == r["journal_timing_sha256"]
        timing = json.loads(file.read_bytes())
        assert len(timing["sent"]) == rows
        measured = metrics(**timing)
        assert measured == r["journal_metrics"]
        if mode == "live":
            visibility = json.loads((home / "message_visibility.json").read_bytes())
            assert len(visibility) == rows
            assert [m["sent"] for m in visibility] == timing["sent"]
            measured["dashboard_s"] = quantiles(m["ready"]-m["sent"] for m in visibility)
            measured["scheduled_to_dashboard_s"] = quantiles(
                m["ready"]-(timing["start"]+i/rate) for i,m in enumerate(visibility))
            measured["dashboard_above_60s"] = sum(m["ready"]-m["sent"] > 60 for m in visibility)
        else:
            assert r["replay_unchanged"]
            measured.update(bulk_phases(r, timing))
        measured.update(trial=home.name, repetition=rep, worker_cpu_s=r["container_cpu_seconds"],
                        worker_peak_bytes=r["worker_peak_bytes"], startup_s=start["startup_s"],
                        broker=resource_window(samples, start["container"], r["primary_wall_window"]),
                        duration_s=r["duration_s"], throughput=r["throughput"], drain_s=r["after_enqueue_s"])
        results.setdefault(backend, []).append(measured)
    comparisons = {}
    for backend in sorted(set(results) - {"kafka"}):
        comparisons[backend] = paired([left["send_to_journal_s"]["p95"]-right["send_to_journal_s"]["p95"]
                                       for left, right in zip(results[backend], results["kafka"])])
    keys = (["dashboard_s", "scheduled_to_dashboard_s", "scheduled_to_journal_s"]
            if mode == "live" else [])
    secondary = {key: {backend: paired([left[key]["p95"]-right[key]["p95"]
                    for left, right in zip(results[backend], results["kafka"])])
                for backend in comparisons} for key in keys}
    return dict(**({"interruptions":refusals} if refusals else {}),
                **({"legacy_timeout":timeout} if timeout else {}),
                **({"separate_control":plan["separate_control"]} if "separate_control" in plan else {}),
                profile=workload, trials=results, producer_control=plan.get("producer_control"),
                redis_minus_kafka_p95_s=comparisons,
                bulk_comparison=bulk_comparison(results) if mode == "bulk" else {},
                secondary_redis_minus_kafka_p95_s=secondary,
                common=shared, plan_sha256=state["plan_sha256"], scope="Paired journal commit p95 in seconds. "
                "Single-node capacities. Broker counters sampled inside inner timer, excluding unsampled edges. "
                "Redis1 changes batch size. Bootstrap intervals are descriptive with five pairs.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--experiment", required=True)
    parser.add_argument("--queue", required=True)
    parser.add_argument("--workload", choices=WORKLOADS, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    value = report(current(args.experiment).resolve(), args.queue, args.workload)
    with args.output.open("x", encoding="utf8") as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
