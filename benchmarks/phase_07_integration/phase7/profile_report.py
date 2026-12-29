"""Freeze measured stage records and resource samples for an isolated run."""
import argparse
from collections import defaultdict
from datetime import datetime
import gzip
import hashlib
import json
from pathlib import Path
import subprocess

from phase7.system_benchmark import summary


def records(project, start, end):
    for service in ("stream", "relay", "analytics", "taskmanager"):
        result = subprocess.run(["docker", "logs", "--since", start, "--until", end,
                                 f"{project}-{service}-1"], stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, check=True)
        for line in result.stdout.splitlines():
            if line.startswith(b"P77 {"):
                yield dict(json.loads(line[4:]), service=service)


def aggregate(events):
    spans = defaultdict(list)
    for event in events:
        spans[event["stage"]].append(event)
    result = {}
    for key, group in spans.items():
        wall = [item["wall_ms"] for item in group]
        cpu = [item["cpu_ms"] for item in group if "cpu_ms" in item]
        result[key] = dict(wall_ms=summary(wall), wall_total_ms=sum(wall),
                           thread_cpu_total_ms=sum(cpu) if cpu else None,
                           errors=sum(item.get("failed", 0) for item in group))
        for field in ("documents", "bson_bytes", "bytes", "acked", "redelivered", "revision_conflicts"):
            if any(field in item for item in group):
                result[key][field] = sum(item.get(field, 0) for item in group)
    return result


def totals(samples):
    def peak(field):
        return max((sum(item.get(field) or 0 for item in sample["containers"].values())
                    for sample in samples), default=None)
    services = defaultdict(list)
    for sample in samples:
        for item in sample["containers"].values():
            if "cpu_ns" in item:
                services[item["service"]].append(item)
    per_service = {}
    for service, series in services.items():
        obs = per_service[service] = {}
        for field in ("cpu_ns", "throttled_ns", "disk_read_bytes", "disk_write_bytes",
                      "rx_bytes", "tx_bytes", "major_faults"):
            pairs = [(a[field], b[field]) for a, b in zip(series, series[1:])
                     if a["started_at"] == b["started_at"] and a["id"] == b["id"]
                     and a.get(field) is not None and b.get(field) is not None]
            obs[field] = sum(b-a for a,b in pairs) if pairs else None
        obs["peak_working_set"] = max(x["working_set_bytes"] for x in series)
        obs["oom"] = any(x["oom_killed"] or x.get("cgroup_v2", {}).get("oom_kill", 0) for x in series)
    return dict(samples=len(samples), errors=sum(len(s["errors"]) for s in samples),
                peak_cores=peak("cpu_cores"), peak_working_set=peak("working_set_bytes"),
                services=per_service)


def archive(path, rows):
    with gzip.open(path, "xt", encoding="utf8") as f:
        for item in rows:
            print(json.dumps(item, separators=(",", ":")), file=f)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--project", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    args = parser.parse_args()
    report = json.loads(args.run.read_bytes())
    start, end = report["started_at"], report["finished_at"]
    events = list(records(args.project, start, end))
    with args.run.with_suffix(".jsonl").open() as f:
        resources = [row for line in f if line.endswith("\n") and
                     start <= (row := json.loads(line))["at"] <= end and row["project"] == args.project]
    if not resources or not events:
        raise RuntimeError("No stage or resource samples for the measurement window")
    stages = aggregate(events)
    stream = report.get("stream", {})
    observed = stream.get("first_observed_analytics", {})
    freshness = [(datetime.fromisoformat(observed[mid]) - datetime.fromisoformat(row["committed_at"])).total_seconds()*1000
                 for mid, row in stream.get("commits", {}).items() if mid in observed]
    if report["status"] == "passed" and len(freshness) != stream["expected"]:
        raise RuntimeError("Incomplete visibility samples")
    folder = args.output
    folder.mkdir(exist_ok=False, parents=True)
    # The original local report contains keys. Retain timing evidence without article identifiers.
    raw = archive(folder/"stages.jsonl.gz", events)
    counters = archive(folder/"resources.jsonl.gz", resources)
    commits = stream.pop("commits", {})
    stream.pop("first_observed_analytics", None)
    stream["unique_keys"] = len({row["article_key"] for row in commits.values()})
    stream["freshness_ms"] = summary(freshness)
    report.get("submission", {}).pop("messages", None)
    report["profile"] = dict(workload=report["profile"], project=args.project, commit=args.commit,
        stages=stages, resources=totals(resources), stages_sha256=raw, resources_sha256=counters,
        visibility=archive(folder/"visibility.jsonl.gz", (
            dict(revision=row["revision"], committed_at=row["committed_at"], visible_at=observed.get(mid))
            for mid, row in commits.items())))
    with (folder/"run.json").open("x", encoding="utf8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
        f.write("\n")


if __name__ == "__main__":
    main()
