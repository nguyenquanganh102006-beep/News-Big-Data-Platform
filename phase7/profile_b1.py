"""B1 RF2, isolated offline RSS, one fresh namespace per S/M/L measurement.

Use the idle infrastructure and model volume from profile_load (4 free slots).
Run python -m phase7.profile_b1 --project a2phase7-bench-sweep77 --execute
    --output data_artifacts/phase77/b1rf2
with PYTHONPATH=src;tests and the selected image in PHASE7_APPS_IMAGE.
Reusing --output skips completed datasets. An interrupted attempt is preserved
and requires inspection and --retry after the stack is idle and drained.
Raw files remain local. Only review report/ and summary.json for publication.
"""
import argparse
from contextlib import contextmanager
import gzip
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

from pymongo import MongoClient

from phase7 import profile_load as load, profile_sweep as sweep, system_benchmark as bench
from phase7.profile_fixtures import frozen
from phase7.profile_oracle import extract


SIZES = {"S": 1000, "M": 5000, "L": 10000}


def validate(payload, expected, size):
    if sha256(payload).hexdigest() != expected["sha256"]:
        raise ValueError("B1 fixture checksum mismatch")
    rows = json.loads(payload)
    keys = {row["article_key"] for row in rows}
    if len(rows) != expected["observations"] or len(keys) != expected["unique_keys"] or len(keys) != size:
        raise ValueError("Wrong number of observations or unique articles")


@contextmanager
def sampler(path, timeout):
    child = subprocess.Popen([sys.executable, "-m", "phase7.profile_resources", "--output", str(path),
                              "--project", sweep.PROJECT, "--duration", str(timeout * 2 + 600)])
    def ready():
        if child.poll() is not None:
            raise RuntimeError("Resource sampler failed to start")
        return path.exists() and path.stat().st_size > 0
    try:
        sweep.wait_until(ready)
        yield
        if child.poll() is not None:
            raise RuntimeError("Resource sampler stopped before the measurement ended")
    finally:
        if child.poll() is None:
            child.terminate()
        child.wait(timeout=30)


def metrics(report, oracle, expected, stages):
    stream = report["stream"]
    n, k = expected["observations"], expected["unique_keys"]
    if (report["status"] != "passed" or report["before_revision"] != 0
            or report["fixture_sha256"] != expected["sha256"] or not report["consistency"]["equal"]
            or not (stream["expected"] == stream["committed"] == stream["analytics_visible"]
                    == oracle["revision"] == n)
            or stream["unique_keys"] != k or oracle["counts"]["catalog"] != k
            or oracle["outbox_replay"] != "verified" or stream["missing_message_ids"]):
        raise ValueError("B1 fixture, replay, cardinality or projection mismatch")
    rate = stream["committed_per_second"]
    matching_rows, matching_ms = 0, 0
    for span in stages:
        if span["stage"] == "matching" and not span.get("failed"):
            matching_rows += span["rows"]
            matching_ms += span["wall_ms"]
    if not matching_rows or not matching_ms:
        raise ValueError("Missing event matching measurements")
    return dict(observations=n, unique_articles=k, repeated_observations=n-k,
                missing_messages=0, duplicate_commits=0, observations_per_second=rate,
                unique_articles_per_second=rate*k/n, committed_messages_per_second=rate,
                matching_input_rows=matching_rows, matching_active_ms=matching_ms,
                matching_rows_per_active_second=1000*matching_rows/matching_ms,
                matching_rows_per_pipeline_second=matching_rows*rate/n,
                latency_ms=stream["bronze_to_analytics_ms"], backlog=report["backlog"],
                resources=report["profile"]["resources"])


def run(args, folder, fixture, expected, context):
    sweep.guard(args.project)
    try:
        backlog = bench.ready_messages(sweep.STACK)
    except RuntimeError as exc:
        # A brand new broker declares the queue when the relay starts.
        if str(exc) != f"Queue {bench.QUEUE} has not been created":
            raise
    else:
        if any(backlog.values()):
            raise RuntimeError("Previous job has not drained")
    if sweep.compose("exec", "-T", "namenode", "hdfs", "getconf", "-confKey", "dfs.replication").strip() != "2":
        raise ValueError("Expected HDFS RF2")
    name = "sweep77_" + uuid4().hex[:16]
    root = "/" + name
    config = sweep.Config(**context["config"])
    settings = dict(config.overrides(), PHASE7_MONGO_DB=name, PHASE7_HDFS_ROOT=root,
                    PHASE7_ANALYTICS_PATH=f"/a2/{name}.duckdb", PHASE77_SLOTS="4",
                    PHASE77_STREAM_CPU="2", PHASE77_STREAM_MEMORY="1280m",
                    PHASE77_PROFILE="1", PHASE7_ENRICH="0")
    os.environ.update(settings)
    frozen(folder/"settings.json", sweep.encode(settings))
    print(fixture.name, name, folder, flush=True)
    sweep.compose("up", "-d", "--no-deps", "--no-build", "--force-recreate", "stream", "relay", "analytics")
    sweep.wait_until(lambda: bench.http(load.API + "/health")[0]["revision"] == 0)
    sweep.wait_until(lambda: sweep.compose("exec", "-T", "relay", "python", "-c",
        "from phase7.storage import WebHDFS; h=WebHDFS(); assert h.replication==2; h.mkdir(''); print('ready')").strip())
    job = sweep.submit(config, args.jar, root)
    frozen(folder/"job.json", sweep.encode({"job_id": job}))
    raw = folder/"raw.json"
    with sampler(raw.with_suffix(".jsonl"), args.timeout):
        load.measure(args, name, fixture, raw)
    after = time.time()*1000

    def checkpoint():
        latest = bench.http(f"{sweep.FLINK}/jobs/{job}/checkpoints")[0]["latest"]
        completed = latest.get("completed") or {}
        return completed.get("trigger_timestamp", 0) > after and completed["id"]

    cp = sweep.wait_until(checkpoint)
    if any(bench.ready_messages(sweep.STACK).values()):
        raise RuntimeError("Residual messages after checkpoint")
    sweep.compose("exec", "-T", "jobmanager", "flink", "cancel", job)
    sweep.wait_until(lambda: sweep.job(job)["state"] == "CANCELED")
    report = folder/"report"
    subprocess.run([sys.executable, "-m", "phase7.profile_report", str(raw), "--project", args.project,
                    "--output", str(report), "--commit", context["commit"]], check=True)
    with MongoClient(sweep.MONGO, serverSelectionTimeoutMS=5000) as client:
        oracle = extract(client[name])
    frozen(report/"oracle.json", sweep.encode(oracle))
    with gzip.open(report/"stages.jsonl.gz", "rt", encoding="utf8") as spans:
        result = metrics(json.loads((report/"run.json").read_bytes()), oracle, expected, map(json.loads, spans))
    result.update(checkpoint=cp, layout=load.verify_layout(root, False), attempt=folder.name,
                  namespace=name, fixture_sha256=expected["sha256"])
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, choices=(sweep.PROJECT,))
    parser.add_argument("--execute", required=True, action="store_true")
    parser.add_argument("--retry", action="store_true")
    parser.add_argument("--sizes", nargs="+", choices=SIZES, default=list(SIZES))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jar", type=Path, default=Path("phase7/flink/target/phase7-batch77.jar"))
    parser.add_argument("--timeout", type=int, default=43200)
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("Expected positive timeout")
    base = Path("data_artifacts/phase77")
    datasets = json.loads(Path("docs/phase7/phase77/datasets.json").read_bytes())["datasets"]
    image = os.environ["PHASE7_APPS_IMAGE"]
    context = dict(commit=bench.command(["git", "rev-parse", "HEAD"]).strip(),
                   image=bench.command(["docker", "image", "inspect", "--format", "{{.Id}}", image]).strip(),
                   config=json.loads((base/"pilot01/summary.json").read_bytes())["selected"],
                   jar_sha256=sha256(args.jar.read_bytes()).hexdigest(), enrichment=False, replication=2)
    for size in args.sizes:
        fixture = base/f"{size}.json"
        validate(fixture.read_bytes(), datasets[size], SIZES[size])
        path = args.output/size
        if (path/"summary.json").exists():
            print("Already completed", size, flush=True)
            continue
        if path.exists() and not args.retry:
            raise FileExistsError(f"Inspect {path} before retrying with --retry")
        folder = path/uuid4().hex
        frozen(folder/"context.json", sweep.encode(context))
        result = run(args, folder, fixture, datasets[size], context)
        frozen(path/"summary.json", sweep.encode(result))
        print(size, result["committed_messages_per_second"], "commits/s", flush=True)


if __name__ == "__main__":
    main()
