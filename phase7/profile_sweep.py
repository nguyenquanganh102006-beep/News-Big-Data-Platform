"""Short Phase 7.7.1 one-factor pilot on a dedicated, pre-started Compose stack.

Start infrastructure including mongo-init, JobManager and a TaskManager with
PHASE77_SLOTS=4 first. No volumes are deleted. Each trial starts new app containers
with its own HDFS namespace, MongoDB and DuckDB file. Only the submitted job is
canceled, after drain. A failed trial stops the sweep for inspection.
"""
import argparse
from dataclasses import asdict, dataclass, replace
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import uuid4

from pymongo import MongoClient

from phase7.gold import read_outbox
from phase7.profile_fixtures import S_SHA, frozen
from phase7.system_benchmark import COMPOSE, command, http, ready_messages


PROJECT = "a2phase7-bench-sweep77"
MONGO = "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2"
FLINK = "http://127.0.0.1:18081"
STACK = ["docker", "compose", "-f", str(COMPOSE), "--project-name", PROJECT,
         "--profile", "stream", "--profile", "analytics"]
FACTORS = (("parallelism", (1, 2, 4)), ("workers", (1, 2, 4)),
           ("batch_size", (8, 16, 32, 64)), ("flush_ms", (100, 250, 500)))


@dataclass(frozen=True)
class Config:
    parallelism: int = 1
    workers: int = 2
    batch_size: int = 16
    flush_ms: int = 250

    def overrides(self):
        return {"PHASE7_STREAM_PARALLELISM": str(self.parallelism),
                "PHASE77_WORKERS": str(self.workers),
                "PHASE77_BATCH_SIZE": str(self.batch_size),
                "PHASE77_FLUSH_MS": str(self.flush_ms)}


LEGACY = Config(workers=1, batch_size=0)


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False, default=str).encode()


def pilot_fixture(path):
    payload = path.read_bytes()
    if sha256(payload).hexdigest() != S_SHA:
        raise ValueError("Expected Phase 7 S checksum")
    # Same UTC day in ascending order, avoiding timing-dependent watermark races.
    # Two historically linked articles at offsets 541 and 550 are 69 min apart.
    rows = sorted(json.loads(payload), key=lambda r: (r["pub_date"], r["article_key"]))[525:557]
    return encode(rows)


FIELDS = {
    "catalog": ("article_key", "raw_fingerprint", "input_fingerprint", "processing_version",
                "accident_label", "duplicate_status", "is_duplicate", "late_arrival", "source",
                "normalized_url", "published_at", "extraction_evidence"),
    "articles": ("input_fingerprint", "extraction_payload", "source", "published_at", "title"),
    "links": ("event_id", "decision", "match_score"),
    "reviews": ("status", "reasons", "input_fingerprint"),
    "events": ("anchor_article_key", "article_count", "total_fatalities", "total_injuries"),
    "extracted": ("extraction_evidence", "input_fingerprint", "fatalities", "injuries"),
}


def logical_state(db, rows):
    """Hash business fields without per-run clocks, namespace or observation IDs."""
    states = {}
    for name, fields in FIELDS.items():
        records = list(db[name].find({}, {k: 1 for k in (*fields, "revision")}).sort("_id", 1))
        states[name] = {"count": len(records), "sha256": sha256(encode(records)).hexdigest()}
    changes = []
    for header in db.revisions.find().sort("_id", 1):
        change = read_outbox(db, header)
        upserts = change["upserts"]
        record, = upserts["catalog"]
        index = len(changes)
        if (change["_id"] != index + 1 or record["_id"] != rows[index]["article_key"]
                or int(record["bronze_reference"].rsplit("#", 1)[1]) != index
                or not record["silver_manifest"].startswith("silver/stream/")
                or record["late_arrival"] is not False):
            raise ValueError("Unexpected revision, order, provenance or watermark flag")
        changes.append((change["_id"], change["source"], change.get("membership_changes"),
                        {table: sorted(row["_id"] for row in docs) for table, docs in upserts.items()},
                        change["deletes"]))
    if len(changes) != len(rows) or states["catalog"]["count"] != len(rows) or not states["extracted"]["count"]:
        raise ValueError("Incomplete fixture or no accident processed")
    states["changes"] = {"count": len(changes), "sha256": sha256(encode(changes)).hexdigest()}
    return states


def select(candidates):
    # Among trials within 5% of the best rate, prefer low tail latency and
    # then lower measured resource use. This is a pilot, not a speedup claim.
    best = max(row["rate"] for row in candidates)
    return min((row for row in candidates if row["rate"] >= .95 * best),
               key=lambda row: (row["p95_ms"], row["peak_ram_bytes"], row["peak_cores"]))


def sweep(run):
    oracle = run(LEGACY)
    picked, cache, rounds = Config(), {}, []
    for factor, values in FACTORS:
        trials = []
        for value in values:
            config = replace(picked, **{factor: value})
            if config not in cache:
                trial = run(config)
                if trial["state"] != oracle["state"]:
                    raise ValueError(f"Pilot business digest mismatch for {config}")
                cache[config] = trial
            trials.append(cache[config])
        winner = select(trials)
        picked = Config(**winner["config"])
        rounds.append({"factor": factor, "trials": [x["namespace"] for x in trials], "chosen": asdict(picked)})
    return {"legacy": oracle, "trials": list(cache.values()), "rounds": rounds, "selected": asdict(picked)}


def wait_until(check, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except OSError:
            pass
        time.sleep(1)
    raise TimeoutError(f"Readiness check timed out: {check.__name__}")


def compose(*args):
    return command([*STACK, *args], timeout=120)


def job(job_id):
    return http(f"{FLINK}/jobs/{job_id}")[0]


def submit(config, jar, root):
    compose("cp", str(jar), "jobmanager:/tmp/sweep77.jar")
    env = dict(config.overrides(), PHASE7_CHECKPOINT_URI=f"hdfs://namenode:8020{root}/flink/checkpoints")
    flags = [item for k, v in env.items() for item in ("-e", f"{k}={v}")]
    result = compose("exec", "-T", *flags, "jobmanager", "bash", "-ec",
                     'export HADOOP_CLASSPATH="$(/opt/hadoop/bin/hadoop classpath --glob)"\n'
                     'exec flink run -d /tmp/sweep77.jar')
    match = re.search(r"JobID\s+([a-f0-9]{32})", result)
    if not match:
        raise RuntimeError("Flink did not report the submitted job ID")
    job_id = match[1]
    wait_until(lambda: job(job_id)["state"] == "RUNNING")
    return job_id


def guard(project):
    if project != PROJECT:
        raise ValueError(f"Only isolated project {PROJECT} allowed")
    for service, port in (("jobmanager", "8081"), ("namenode", "9870"), ("mongo", "27017")):
        if compose("port", service, port).strip() != {
            "8081": "127.0.0.1:18081", "9870": "127.0.0.1:19877", "27017": "127.0.0.1:27027"
        }[port]:
            raise ValueError(f"Wrong project endpoint for {service}")
    overview = http(FLINK + "/overview")[0]
    if overview["slots-total"] != 4 or overview["slots-available"] != 4:
        raise RuntimeError("Need four free Flink slots and no existing job")
    if any(j["state"] not in {"FINISHED", "CANCELED", "FAILED"} for j in http(FLINK + "/jobs/overview")[0]["jobs"]):
        raise RuntimeError("Found another active job")


def trial(args, config, fixture, rows):
    guard(args.project)
    name = "sweep77_" + uuid4().hex[:16]
    root = "/" + name
    raw = args.output / (name + ".json")
    settings = dict(config.overrides(), PHASE7_MONGO_DB=name, PHASE7_HDFS_ROOT=root,
                    PHASE7_ANALYTICS_PATH=f"/a2/{name}.duckdb", PHASE77_SLOTS="4",
                    PHASE77_STREAM_CPU="2", PHASE77_STREAM_MEMORY="1280m", PHASE7_ENRICH="0")
    os.environ.update(settings)
    print(name, config, flush=True)
    frozen(args.output / (name + ".config.json"), encode(settings))
    compose("up", "-d", "--no-build", "--no-deps", "--force-recreate", "stream", "relay", "analytics")
    if args.model_dir:
        compose("cp", str(args.model_dir) + "/.", "stream:/app/data/models/fastembed/")
        args.model_dir = None
    wait_until(lambda: http("http://127.0.0.1:18084/health")[0]["revision"] == 0)
    wait_until(lambda: compose("exec", "-T", "relay", "python", "-c",
                              "from phase7.storage import WebHDFS; WebHDFS().mkdir(''); print('ready')").strip())
    if any(ready_messages(STACK).values()):
        raise RuntimeError("Nonempty broker, previous run may have failed")
    job_id = submit(config, args.jar, root)
    subprocess.run([sys.executable, "-m", "phase7.system_benchmark", "measure", "--fixture", str(fixture),
                    "--output", str(raw), "--project", PROJECT, "--mongo", MONGO, "--database", name,
                    "--hdfs-root", root, "--timeout", str(args.timeout), "--sample-interval", "1"],
                   check=True)
    report = json.loads(raw.read_bytes())
    if report["status"] != "passed" or report["before_revision"] != 0 or any(ready_messages(STACK).values()):
        raise RuntimeError("Invalid starting revision, failed trial or residual backlog")
    cp_url = f"{FLINK}/jobs/{job_id}/checkpoints"
    # Require a completed checkpoint triggered after drain before canceling.
    boundary = time.time() * 1000
    def confirmed():
        cp = http(cp_url)[0]
        if (cp["latest"].get("completed") or {}).get("trigger_timestamp", 0) > boundary:
            return cp
    checkpoints = wait_until(confirmed)
    with MongoClient(MONGO, serverSelectionTimeoutMS=5000) as client:
        state = logical_state(client[name], rows)
    compose("exec", "-T", "jobmanager", "flink", "cancel", job_id)
    wait_until(lambda: job(job_id)["state"] == "CANCELED")
    metrics = {
        "namespace": name, "config": asdict(config), "raw": raw.name, "run_id": report["run_id"],
        "state": state, "job": job_id, "checkpoints": checkpoints["counts"],
        "rate": report["stream"]["committed_per_second"],
        "p95_ms": report["stream"]["bronze_to_analytics_ms"]["p95"],
        "peak_ram_bytes": report["resources"]["memory_bytes"]["max"],
        "peak_cores": report["resources"]["cpu_cores"]["max"],
    }
    frozen(args.output / (name + ".result.json"), encode(metrics))
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, choices=[PROJECT])
    parser.add_argument("--execute", required=True, action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, default=Path("data_artifacts/phase77/S.json"))
    parser.add_argument("--model-dir", type=Path)
    parser.add_argument("--timeout", type=int, default=240)
    args = parser.parse_args()
    payload = pilot_fixture(args.fixture)
    fixture = args.output / "pilot.json"
    frozen(fixture, payload)
    context = {"fixture_hash": sha256(payload).hexdigest(), "jar_hash": sha256(args.jar.read_bytes()).hexdigest(),
               "app_image": command(["docker", "image", "inspect", "--format", "{{.Id}}",
                                     os.environ.get("PHASE7_APPS_IMAGE", "a2phase7-apps")]).strip(),
               "compose_hash": sha256(COMPOSE.read_bytes()).hexdigest(),
               "profile": os.environ.get("PHASE77_PROFILE", "0")}
    frozen(args.output / "context.json", encode(context))
    completed = {}
    for path in sorted(args.output.glob("sweep77_*.result.json")):
        result = json.loads(path.read_bytes())
        completed[Config(**result["config"])] = result
    def run(config):
        return completed.get(config) or trial(args, config, fixture, json.loads(payload))
    report = sweep(run)
    frozen(args.output / "summary.json", (json.dumps(report, indent=2) + "\n").encode())
    print(report["selected"])


if __name__ == "__main__":
    main()
