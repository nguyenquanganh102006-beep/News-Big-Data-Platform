"""Validate and report P5 N5 medians. Per-trial p95, never pooled across trials."""
from collections import defaultdict
import json
import math
from pathlib import Path
from statistics import median
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cache_latency import QUERIES, summarize
from cache_series import schedule
from experiment import digest


def require(valid):
    if not valid:
        raise ValueError("Inconsistent P5 cache series evidence")


def load_trial(home, series, index, job):
    record = series["completed"][index]
    require(record["path"] == f"trial-{index:02d}/trial.json")
    path = home / record["path"]
    require(digest(path) == record["sha256"])
    value = json.loads(path.read_bytes())
    require(value["status"] == "passed" and all(value[k] == record[k] == v for k, v in job.items()))
    require(all(value[k] == series[k] for k in ("core_sha256", "source_database_sha256", "answers_sha256")))
    require(value["script_sha256"] == series["harness_sha256"]["cache_latency.py"])
    require(value["query_order"] == list(QUERIES) and len(set(value["generation_sha256"])) == 2)
    samples = path.parent / "samples.json"
    require(digest(samples) == value["samples_sha256"])
    rows = json.loads(samples.read_bytes())
    clients = job["clients"]
    phases = [("cold", 0, 1), ("warm_before", 0, 25), ("invalidate", 1, 1),
              ("warm_after", 1, 25), ("forced_miss", 1, 10)]
    require(len(rows) == value["packs"] == 62 * clients)
    for reader in range(clients):
        require([r["phase"] for r in rows if r["reader"] == reader] ==
                [phase for phase, _, rounds in phases for _ in range(rounds)])
    for row in rows:
        require(set(row["ms"]) == set(QUERIES) and len(row["outcomes"]) == len(QUERIES))
        require(all(math.isfinite(ms) and ms >= 0 for ms in row["ms"].values()))
        require(math.isclose(row["pack_ms"], 1000 * (row["end"] - row["start"]), abs_tol=1e-5))
        require(row["pack_ms"] >= sum(row["ms"].values()) > 0)
    require(summarize(rows, clients, phases, job["backend"]) == value["metrics"])
    return value


def report(path):
    series = json.loads(path.read_bytes())
    require(series["status"] == "passed" and series["production_pointer_unchanged"]
            and series["business_source_unchanged"])
    require(series["jobs"] == schedule() and len(series["completed"]) == 45)
    for name in ("cache_latency.py", "cache_series.py", "query_pack.py", "query_cache.py"):
        require(digest(path.parent / "harness_source" / name) == series["harness_sha256"][name])
    groups = defaultdict(list)
    for index, job in enumerate(series["jobs"]):
        groups[job["backend"], job["clients"]].append(load_trial(path.parent, series, index, job))
    output = []
    for (backend, clients), trials in sorted(groups.items()):
        require(len(trials) == 5)
        phases = {}
        for phase in trials[0]["metrics"]:
            samples = [t["metrics"][phase] for t in trials]
            phases[phase] = dict(
                pack_p95_ms=median(s["pack_ms"]["p95"] for s in samples),
                pack_p50_ms=median(s["pack_ms"]["p50"] for s in samples),
                pack_p95_ms_by_trial=[s["pack_ms"]["p95"] for s in samples],
                query_p95_ms={q: median(s["query_ms"][q]["p95"] for s in samples) for q in QUERIES},
                packs_per_s=median(s["pack_ms"]["n"] / s["elapsed_s"] for s in samples),
                outcomes={k: sum(s["outcomes"].get(k, 0) for s in samples) for k in ("hit", "miss", "direct")})
        output.append(dict(backend=backend, clients=clients, phases=phases,
                           worker_cpu_s=median(t["worker_cpu_s"] for t in trials),
                           worker_peak_bytes=median(t["peak_worker_bytes"] for t in trials)))
    return dict(scope=series["scope"], series_sha256=digest(path), answers_sha256=series["answers_sha256"],
                origin=series["origin_trial"], dataset_sha256=series["dataset_sha256"], results=output,
                trials=len(series["jobs"]), packs=sum(t["packs"] for group in groups.values() for t in group))


if __name__ == "__main__":
    result = report(Path(sys.argv[1]))
    with Path(sys.argv[2]).open("x", encoding="utf8") as target:
        json.dump(result, target, indent=2, allow_nan=False)
