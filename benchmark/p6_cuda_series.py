"""Audit P6 repetitions on a frozen harness and summarize paired dashboard reads."""
import argparse
import json
from pathlib import Path
from statistics import median
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/"benchmark/roles"), str(ROOT/"src")]
from broker_report import paired
from experiment import current, digest
from replay_phase_report import report


def measurements(row, config):
    timing = row["timing"]
    fresh = [p for p in row["publications"] if not p["reused"]]
    if not fresh or any(p.get("accelerator") != config for p in fresh):
        raise ValueError("Missing or changed hardware configuration")
    latency = timing["live_send_to_visible_s"]
    if (latency["n"] != 1000 or not 0 < row["memory_peak_bytes"] <= config["memory_max"]
            or not row["container_cpu_s"] > 0 or not timing["active_s"] > 0):
        raise ValueError("Incomplete resource or timing sample")
    return dict(id=row["trial_id"], p50_s=latency["p50"], p95_s=latency["p95"],
                p99_s=latency["p99"], above_60s=timing["above_60s"],
                total_s=timing["active_s"], drain_s=timing["drain_s"],
                history_visible_s=timing["history_visible_s"],
                live_per_s=1000/timing["active_s"], cpu_s=row["container_cpu_s"],
                memory_bytes=row["memory_peak_bytes"], peak_pending=timing["peak_pending"])


def series(exp, count):
    if count not in range(1, 6):
        raise ValueError("Expected 1 to 5 full rounds")
    trials, runs, reference = {}, set(), {}
    config = harness = None
    orders = []
    for i in range(1, count+1):
        q = "p6_mixed_cuda_v2" + (f"_r{i}" if i > 1 else "")
        audit = report(exp, q)["trials"]
        state = json.loads((exp/(q+".json")).read_bytes())
        plan = json.loads((exp/(q+"_plan.json")).read_bytes())
        orders.append([j["name"] for j in plan["jobs"]])
        if set(orders[-1]) != set(audit) or len(orders[-1]) != 6:
            raise ValueError("Invalid run order")
        for name, evidence in audit.items():
            path = Path(state["steps"][name]["evidence"]["path"])
            row = json.loads(path.read_bytes())
            if digest(path) != evidence["proof"] or row["trial_id"] in runs:
                raise ValueError("Changed or duplicate trial")
            runs.add(row["trial_id"])
            identity = (row["facts_sha256"], row["core_sha256"], row["audit_sha256"],
                        [(p["keys_sha256"], p["answer_sha256"]) for p in row["publications"]])
            if reference.setdefault(name, identity) != identity:
                raise ValueError("Journal, Gold or inputs changed between rounds")
            if config is None:
                config = row["publications"][0]["accelerator"]
                harness = row["harness_sha256"]
                if (config["threads"] != 16 or config["memory_max"] != 5*2**30
                        or config["providers"][0] != "CUDAExecutionProvider"
                        or config["cpu_max"] != "1600000 100000" or not harness):
                    raise ValueError("Unexpected CPU, RAM or encoder provider")
            if row["harness_sha256"] != harness:
                raise ValueError("Harness changed")
            sample = measurements(row, config)
            sample.update(proof=evidence["proof"], p95_offset=evidence["p95_observation"])
            trials.setdefault(name, []).append(sample)
    medians, differences = {}, {}
    if count == 5:
        for name, rows in trials.items():
            medians[name] = {k: median(r[k] for r in rows)
                             for k, v in rows[0].items() if isinstance(v, (float, int))}
        for profile in ("holdout", "overlap"):
            for left, right in (("lambda","batch"), ("kappa","batch"), ("kappa","lambda")):
                a, b = (trials[f"mixed_{s}_{profile}"] for s in (left,right))
                differences[f"{profile}_{left}_minus_{right}"] = {
                    key: paired([x[key]-y[key] for x,y in zip(a,b)])
                    for key in ("p95_s", "total_s", "drain_s", "cpu_s")}
    return dict(rounds=count, runs=len(runs), config=config, order=orders,
                ranking_eligible=False, trials=trials, medians=medians, differences=differences,
                scope="Mixed dashboard replay only. 1000 live offsets per trial, no browser. "
                      "Differences paired by round. No W5 correction timing included.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment")
    parser.add_argument("output", type=Path)
    parser.add_argument("--rounds", type=int, default=5)
    args = parser.parse_args()
    data = series(current(args.experiment).resolve(), args.rounds)
    payload = json.dumps(data, indent=2, allow_nan=False)
    with args.output.open("x", encoding="utf8") as handle:
        handle.write(payload)
