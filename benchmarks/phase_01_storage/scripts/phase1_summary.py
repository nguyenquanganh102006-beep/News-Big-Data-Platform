"""Validate Phase 1 pairs and produce long-form, per-measurement summaries."""
import argparse
import csv
import json
from pathlib import Path
from statistics import mean
from scripts.phase02_metrics import compare
from scripts.phase1_storage import CASES, ROOT


def read(path):
    return json.loads(path.read_bytes())


def summarize(folder):
    raw = folder/"raw"
    metrics = []
    for case, (_, _, nodes, rf) in CASES.items():
        pair = read(raw/f"{case}.json")
        if len(pair["runs"]) != 2 or not compare(raw/"local.json", raw/f"{case}.json"):
            raise ValueError("inconsistent output for " + case)
        values = []
        for i, run in enumerate(pair["runs"], 1):
            row = read(raw/f"{case}-{i}.json")
            if (not row["integrity"] or row["run"] != i or row["case"] != case or
                row["full_rows"] != run["output"]["rows"] or run["metrics"]["completed"] != 3211):
                raise ValueError("incomplete run " + case)
            if nodes and (not row["intact_restored"] or row["allocated_bytes"] != rf*row["logical_bytes"]
                          or row["replicas"] != [rf]*row["files"]):
                raise ValueError("replica or recovery mismatch " + case)
            entry = {**run["metrics"], **row}
            if nodes:
                # Generic framework sees just the empty client-side workdir for remote stores.
                for key in ("initial_bytes", "final_bytes", "delta_bytes"):
                    entry.pop(key, None)
            if row.get("resumed_files"):
                # No interpolation of unobserved CPU, disk traffic or time.
                for key in list(entry):
                    if key.startswith(("host_", "client_", "cpu_", "peak_", "processing_", "workload_",
                                       "articles_per_", "completed_by_", "over_target", "prepare_")):
                        del entry[key]
            values.append(entry)
        for name in sorted(set(values[0]) | set(values[1])):
            a, b = [v.get(name) for v in values]
            if name in ("run", "rf", "nodes") or any(type(x) not in (float, int, bool, type(None)) for x in (a,b)):
                continue
            both = a is not None and b is not None
            metrics.append((case, name, a, b, mean([a,b]) if both else None, abs(a-b) if both else None))
    with (folder/"summary.csv").open("w", encoding="utf8", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["case","metric","run_1","run_2","mean","absolute_difference"])
        writer.writerows(metrics)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--folder", type=Path, default=ROOT/"docs/benchmark/phase_1")
    summarize(parser.parse_args().folder)
