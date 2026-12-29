"""Archive a completed Phase 7.7.1 sweep without fixture contents or article IDs.

Run once after profile_sweep completes. This is an offline operation. Keep the
original observation payloads locally. The archive retains commit/visibility
timestamps in revision order, resource samples, configuration and result digests.
"""
import argparse
import gzip
from hashlib import sha256
import json
from pathlib import Path
import re

from phase7.profile_sweep import Config, sweep


def sanitized(report, result, fixture_hash):
    stream = report["stream"]
    count = report["fixture_rows"]
    commits = stream["commits"]
    observed = stream["first_observed_analytics"]
    messages = report["submission"]["messages"]
    if (report["status"] != "passed" or report["run_id"] != result["run_id"]
            or report["fixture_sha256"] != fixture_hash or report["before_revision"] != 0
            or not report["consistency"]["equal"] or stream["missing_message_ids"]
            or count != stream["expected"] or len(commits) != count
            or commits.keys() != observed.keys() or commits.keys() != messages.keys()
            or any(row["article_key"] != messages[mid] for mid, row in commits.items())
            or sorted(row["revision"] for row in commits.values()) != list(range(1, count + 1))):
        raise ValueError("Inconsistent pilot run or missing observations")
    samples = [
        {"revision": row["revision"], "committed_at": row["committed_at"], "visible_at": observed[mid]}
        for mid, row in sorted(commits.items(), key=lambda pair: pair[1]["revision"])
    ]
    public = {k: report[k] for k in (
        "version", "run_id", "started_at", "finished_at", "fixture_sha256", "fixture_rows",
        "profile", "status", "containers_and_queue", "before_revision", "initial_queue",
        "disk_before", "bursts", "backlog", "resources", "disk_after", "http_errors"
    ) if k in report}
    public["stream"] = {k: stream[k] for k in (
        "expected", "committed", "analytics_visible", "dashboard_ms", "committed_per_second",
        "bronze_to_gold_ms", "gold_to_analytics_ms", "bronze_to_analytics_ms"
    ) if k in stream}
    public["stream"].update(unique_keys=len(set(messages.values())), samples=samples)
    public["submission"] = {k: report["submission"][k] for k in ("started", "published")}
    public["submission"]["manifest_count"] = len(report["submission"]["manifests"])
    # Membership keys in the local full report are event IDs.
    checks = report["consistency"].copy()
    checks["checked_memberships"] = list(checks["checked_memberships"].values())
    public["consistency"] = checks
    return public


def archive(source, output, commit):
    if not re.fullmatch("[a-f0-9]{7,40}", commit):
        raise ValueError("Provide the Git revision used to run the sweep")
    if output.resolve().is_relative_to(source.resolve()):
        raise ValueError("Choose an output directory outside the source")
    summary = json.loads((source / "summary.json").read_bytes())
    context = json.loads((source / "context.json").read_bytes())
    by_config = {Config(**r["config"]): r for r in [summary["legacy"], *summary["trials"]]}
    if sweep(by_config.__getitem__) != summary:
        raise ValueError("Pilot selection differs from the recorded trial results")
    records = []
    for result in by_config.values():
        name = result["namespace"]
        if not re.fullmatch("sweep77_[a-f0-9]{16}", name):
            raise ValueError("Invalid trial namespace")
        config = json.loads((source / (name + ".config.json")).read_bytes())
        metrics = json.loads((source / (name + ".result.json")).read_bytes())
        if metrics != result or not Config(**result["config"]).overrides().items() <= config.items():
            raise ValueError("Trial files disagree with sweep summary")
        data = (source / (name + ".json")).read_bytes()
        raw = sanitized(json.loads(data), result, context["fixture_hash"])
        records.append({"config": {k: config[k] for k in (
            "PHASE7_STREAM_PARALLELISM", "PHASE77_WORKERS", "PHASE77_BATCH_SIZE",
            "PHASE77_FLUSH_MS", "PHASE77_SLOTS", "PHASE77_STREAM_CPU", "PHASE77_STREAM_MEMORY",
            "PHASE7_ENRICH", "PHASE7_MONGO_DB", "PHASE7_ANALYTICS_PATH", "PHASE7_HDFS_ROOT"
        ) if k in config}, "result": result, "raw": raw, "source_sha256": sha256(data).hexdigest()})
    raw_lines = b"".join((json.dumps(r, sort_keys=True, separators=(",", ":"), allow_nan=False)
                          + "\n").encode() for r in records)
    compressed = gzip.compress(raw_lines, mtime=0)
    summary.update(commit=commit, context=context, archive="trials.jsonl.gz",
                   archive_sha256=sha256(compressed).hexdigest(), trial_count=len(records))
    output.mkdir(parents=True, exist_ok=False)
    (output / "trials.jsonl.gz").write_bytes(compressed)
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf8", newline="\n")
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("data_artifacts/phase77/pilot01"))
    parser.add_argument("--output", type=Path, default=Path("docs/phase7/phase77/pilot01"))
    parser.add_argument("--commit", required=True)
    args = parser.parse_args()
    print(archive(args.source, args.output, args.commit)["archive_sha256"])
