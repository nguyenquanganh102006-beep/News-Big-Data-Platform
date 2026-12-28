"""B3/B5 paired replay on a prestarted, idle Phase 7.7 sweep stack.

The warm-up consists of the real 32-key pilot and two controlled reports six
hours apart. The latter exercise reconciliation across the 4h/72h boundary.
The measured input consists of the next day's 128 S keys plus two fresh,
controlled crash reports. The cutoff excludes this new partition from Batch.
All trials start in a new namespace. No volumes or databases are removed.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
from threading import Event
import time
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from pymongo import MongoClient

from phase7 import profile_sweep as sweep, system_benchmark as bench
from phase7.gold import read_outbox
from phase7.profile_fixtures import frozen
from phase7.profile_oracle import extract
from phase7.relay import normalized_bronze

API = "http://127.0.0.1:18084"
MODES = ("control", "B3", "B5-1", "B5-4", "B5-8")
QUERIES = ("Q1", "Q2", "Q3", "Q8")


def verify_layout(root, concurrent):
    """Check actual per-file policy outside the timed section, including manifests."""
    listing = sweep.compose("exec", "-T", "namenode", "hdfs", "dfs", "-ls", "-R",
                            root + "/bronze", root + "/silver")
    counts = Counter()
    for line in listing.splitlines():
        if not line.startswith("-"):
            continue
        _, replication, _, _, _, _, _, path = line.split(maxsplit=7)
        if not path.startswith(root + "/") or replication != "2":
            raise ValueError(f"Expected RF2 in {root}: {line}")
        if path.endswith(".orc"):
            parts = path.removeprefix(root + "/").split("/")
            counts["/".join(parts[:2]) if parts[0] == "silver" else parts[0]] += 1
    expected = {"bronze", "silver/stream"} | ({"silver/batch"} if concurrent else set())
    if set(counts) != expected:
        raise ValueError(f"Unexpected ORC layers: {counts}")
    return {"replication": 2, "orc_files": dict(counts)}


def checksum(obj):
    return sha256(sweep.encode(obj)).hexdigest()


def fixtures(path):
    from phase7.check_parity import fixtures as examples

    base = json.loads(sweep.pilot_fixture(path))  # authenticates the S file
    all_rows = sorted(json.loads(path.read_bytes()), key=lambda r: (r["pub_date"], r["article_key"]))
    fresh = all_rows[572:700]
    day = datetime.fromisoformat(base[-1]["pub_date"]).astimezone(timezone.utc)
    cutoff = day.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    _, crash, followup = examples()
    for i, example in enumerate((crash, followup)):
        for target, suffix, stamp in (
            (base, "seed", cutoff - timedelta(hours=8 - 6*i)),
            (fresh, "live", cutoff + timedelta(hours=4+i, minutes=30)),
        ):
            link = f"https://6abc.com/phase77-fictional-{suffix}-{i}.html"
            row = dict(example, link=link, pub_date=stamp.isoformat(),
                       crawled_at=(stamp + timedelta(minutes=1)).isoformat())
            row["article_key"] = normalized_bronze(row)["article_key"]
            target.append(row)
    fresh.sort(key=lambda r: (r["pub_date"], r["article_key"]))
    if (len({row["article_key"] for row in base + fresh}) != 164
            or not all(cutoff - timedelta(days=1) <= datetime.fromisoformat(r["pub_date"]) < cutoff for r in base)
            or not all(cutoff <= datetime.fromisoformat(r["pub_date"]) < cutoff + timedelta(days=1) for r in fresh)):
        raise ValueError("Expected two disjoint UTC partitions of 34 and 130 keys")
    return base, fresh, cutoff.isoformat()


# Run the installed command, wrapping its exact window and transaction calls.
# Do not include container startup, Python imports or the release gate in the
# actual overlap. A real conflict must still pass through the normal retry code.
BATCH = """
import json,sys,time
from datetime import datetime,timezone
from phase7 import batch
from phase7.gold import GoldStore, RevisionConflict
def stamp():
    return datetime.now(timezone.utc).isoformat()
window,commit=batch.run_window,GoldStore.commit
stats={'attempts':0,'conflicts':0}
def measured_commit(*args, **kwargs):
    stats['attempts']+=1
    try:
        return commit(*args, **kwargs)
    except RevisionConflict:
        stats['conflicts']+=1
        raise
def measured_window(store, storage, bounds, **kwargs):
    deadline=time.monotonic()+90
    # The controlled live event starts at offset 39. Release after the first
    # 34 warm-up and 34 fresh commits, so no setup time counts as overlap.
    while store.db.head.find_one({'_id':'gold'})['revision'] < 68:
        if time.monotonic() >= deadline:
            raise TimeoutError('No initial streaming commits')
        time.sleep(.05)
    stats['started']=stamp()
    revision=window(store,storage,bounds,**kwargs)
    stats.update(finished=stamp(), revision=revision)
    print('WINDOW '+json.dumps(stats),flush=True)
    return revision
GoldStore.commit=measured_commit
batch.run_window=measured_window
batch.main()
"""


def timed_batch(compose, timeout, cutoff):
    started = bench.now()
    output = bench.command([*compose, "run", "--rm", "--no-deps", "-T", "--entrypoint", "python",
                            "-e", "HF_HUB_OFFLINE=1", "batch", "-c", BATCH, "--cutoff", cutoff,
                            "--no-enrich"], timeout=timeout)
    window, = [json.loads(line[7:]) for line in output.splitlines() if line.startswith("WINDOW ")]
    if not window["revision"] or window["attempts"] != window["conflicts"] + 1:
        raise RuntimeError("Missing Batch commit or incomplete retry evidence")
    window["seconds"] = (datetime.fromisoformat(window["finished"]) -
                         datetime.fromisoformat(window["started"])).total_seconds()
    return {"command_started": started.isoformat(), "command_finished": bench.now().isoformat(),
            "window": window, "cutoff": cutoff, "status": "command_finished"}


def dashboard(client_id, db, stop, event_id, records):
    index = client_id
    while not stop.is_set():
        query = QUERIES[index % len(QUERIES)]
        index += 1
        source = bench.mongo_head(db)
        row = {"client": client_id, "query": query, "head_before": source, "start": bench.now().isoformat()}
        try:
            params = {"Q8": {"event_id": event_id}, "Q2": {"grain": "day"}}.get(query, {})
            response, latency = bench.http(f"{API}/analytics/{query}", params)
            if response["query_id"] != query or "result" not in response or response.get("degraded"):
                raise ValueError("Invalid analytical response")
            row.update(ms=latency, revision=response["revision"], gap=max(0, source - response["revision"]))
        except (OSError, ValueError, KeyError) as error:
            row["error"] = type(error).__name__
        row["end"] = bench.now().isoformat()
        records.append(row)


def dashboard_metrics(records, clients, start, end):
    # Only requests fully inside both active intervals contribute to B5.
    interval = [r for r in records if start <= datetime.fromisoformat(r["start"])
                and datetime.fromisoformat(r["end"]) <= end]
    hits = [r for r in interval if "error" not in r]
    if end <= start or {r["client"] for r in hits} != set(range(clients)):
        raise ValueError("Not all clients completed requests during concurrent work")
    elapsed = (end - start).total_seconds()
    return {"clients": clients, "seconds": elapsed, "completed": len(hits),
            "qps": len(hits) / elapsed, "errors": len(interval) - len(hits),
            "error_rate": 1 - len(hits)/len(interval), "latency_ms": bench.summary([r["ms"] for r in hits]),
            "gap": bench.summary([r["gap"] for r in hits]), "stale_reads": sum(r["gap"] > 0 for r in hits),
            "stale_rate": sum(r["gap"] > 0 for r in hits) / len(hits),
            "queries": {q: bench.summary([r["ms"] for r in hits if r["query"] == q]) for q in QUERIES}}


def audit(db, report, base, fresh, clients, records):
    stream = report["stream"]
    if not (stream["committed"] == stream["analytics_visible"] == len(fresh)):
        raise ValueError("Incomplete stream")
    oracle = extract(db)
    if oracle["revision"] != len(base) + len(fresh) + int(report["profile"] == "C"):
        raise ValueError("Unexpected additional or missing commit")
    result = {"oracle": oracle, "rate": stream["committed_per_second"],
              "latency_ms": stream["bronze_to_analytics_ms"], "resources": report["resources"],
              "freshness_ms": stream["gold_to_analytics_ms"]}
    keys = {r["article_key"] for r in base + fresh}
    consistency = bench.consistency(db, API, keys)
    if not consistency["equal"] or not consistency["affected_event_count"]:
        raise ValueError("Gold and DuckDB disagree")
    result["membership_check"] = consistency
    if report["profile"] == "B":
        return result
    window = report["batch"]["window"]
    batch = read_outbox(db, db.revisions.find_one({"_id": window["revision"]}))
    if batch["source"] != "batch" or {r["_id"] for r in batch["upserts"]["catalog"]} != {
            row["article_key"] for row in base}:
        raise ValueError("Cutoff did not reconcile exactly the warm-up partition")
    if any(r.get("duplicate_status") in (None, "unchecked") for r in batch["upserts"]["catalog"]):
        raise ValueError("No L1 evidence")
    delta = batch.get("membership_changes", [])
    if not delta:
        raise ValueError("No Batch membership mutation")
    start, end = (datetime.fromisoformat(window[k]) for k in ("started", "finished"))
    stamps = [datetime.fromisoformat(r["committed_at"]) for r in stream["commits"].values()]
    start, end = max(start, min(stamps)), min(end, max(stamps))
    changes = [read_outbox(db, h) for h in db.revisions.find({
        "source": "stream", "_id": {"$gt": len(base)}, "committed_at": {"$gte": start, "$lte": end}
    }).sort("_id", 1)]
    memberships = [m for c in changes for m in c.get("membership_changes", [])]
    if end <= start or not memberships:
        raise ValueError("No streaming event change inside the actual Batch window")
    result["overlap"] = {"started": start.isoformat(), "finished": end.isoformat(),
        "commits": len(changes), "batch": window, "batch_membership": delta,
        "stream_commits_per_second": len(changes)/(end-start).total_seconds(),
        "batch_retries": window["attempts"]-1,
        "stream_membership": memberships, "batch_delta_sha256": checksum(delta),
        "stream_delta_sha256": checksum(memberships)}
    visible = stream["first_observed_analytics"]
    freshness = [(datetime.fromisoformat(visible[mid]) - stamp).total_seconds() * 1000
                 for mid, row in stream["commits"].items()
                 if start <= (stamp := datetime.fromisoformat(row["committed_at"])) <= end]
    result["overlap"]["gold_to_analytics_ms"] = bench.summary(freshness)
    if clients:
        result["dashboard"] = dashboard_metrics(records, clients, start, end)
    return result


def measure(args, name, path, output, *, concurrent=False):
    bench.measure(SimpleNamespace(fixture=path, output=output, database=name, project=args.project,
        compose=bench.COMPOSE, mongo=sweep.MONGO, hdfs_root="/" + name, analytics=API,
        namenode="http://127.0.0.1:19877", timeout=args.timeout, profile="C" if concurrent else "B",
        concurrent_batch=concurrent, recovery=False, burst_size=0, sample_interval=1, poll_interval=.25))
    return json.loads(output.read_bytes())


def run(args, config, mode, base, fresh, cutoff):
    sweep.guard(args.project)
    try:
        queued = bench.ready_messages(sweep.STACK)
    except RuntimeError as exc:
        # A fresh RabbitMQ volume has no queue until relay declares it.
        if str(exc) != f"Queue {bench.QUEUE} has not been created":
            raise
    else:
        if any(queued.values()):
            raise RuntimeError("Refusing a nonempty input queue")
    if sweep.compose("exec", "-T", "namenode", "hdfs", "getconf", "-confKey", "dfs.replication").strip() != "2":
        raise RuntimeError("Expected HDFS default RF2")
    name = "sweep77_" + uuid4().hex[:16]
    root = "/" + name
    settings = dict(config.overrides(), PHASE7_MONGO_DB=name, PHASE7_HDFS_ROOT=root,
                    PHASE7_ANALYTICS_PATH=f"/a2/{name}.duckdb", PHASE77_SLOTS="4",
                    PHASE77_STREAM_CPU="2", PHASE77_STREAM_MEMORY="1280m", PHASE7_ENRICH="0",
                    PHASE7_APPS_IMAGE=os.environ.get("PHASE7_APPS_IMAGE", "a2phase7-apps"))
    os.environ.update(settings)
    path = args.output / mode
    path.mkdir(exist_ok=False)
    frozen(path/"config.json", sweep.encode(settings))
    print(mode, name, flush=True)
    sweep.compose("up", "-d", "--no-deps", "--no-build", "--force-recreate", "stream", "relay", "analytics")
    sweep.wait_until(lambda: bench.http(API + "/health")[0]["revision"] == 0)
    sweep.wait_until(lambda: sweep.compose("exec", "-T", "relay", "python", "-c",
        "from phase7.storage import WebHDFS; h=WebHDFS(); assert h.replication==2; h.mkdir(''); print('ready')").strip())
    job_id = sweep.submit(config, args.jar, root)
    frozen(path/"job.json", sweep.encode({"job_id": job_id}))
    warmup = measure(args, name, args.output/"base.json", path/"warmup.json")
    if warmup["before_revision"] != 0:
        raise ValueError("Warm-up started with prior data")
    with MongoClient(sweep.MONGO, tz_aware=True, serverSelectionTimeoutMS=5000) as client:
        db = client[name]
        initial = sweep.logical_state(db, base)
        frozen(args.output/"initial.json", sweep.encode(initial))
        event = db.links.find_one({"_id": {"$in": [r["article_key"] for r in base[:32]]}})
        if not event:
            raise ValueError("No real event for Q8")
        clients = int(mode.split("-")[1]) if mode.startswith("B5") else 0
        records, stop = [], Event()
        with ThreadPoolExecutor(max_workers=max(1, clients)) as pool:
            active = [pool.submit(dashboard, i, db, stop, event["event_id"], records) for i in range(clients)]
            try:
                with patch.object(bench, "timed_batch", lambda stack, limit: timed_batch(stack, limit, cutoff)):
                    report = measure(args, name, args.output/"fresh.json", path/"raw.json",
                                     concurrent=mode != "control")
            finally:
                stop.set()
                for future in active:
                    future.result()
                if clients:
                    frozen(path/"queries.jsonl", b"".join(sweep.encode(row)+b"\n" for row in records))
        result = audit(db, report, base, fresh, clients, records)
    # Keep every failed or partial run for diagnosis. Cancel only our own job
    # after a fresh checkpoint with a fully drained queue.
    boundary = time.time()*1000
    def checkpoint():
        data = bench.http(f"{sweep.FLINK}/jobs/{job_id}/checkpoints")[0]
        completed = data["latest"].get("completed") or {}
        return completed.get("trigger_timestamp", 0) > boundary and completed["id"]
    result["checkpoint"] = sweep.wait_until(checkpoint)
    if any(bench.ready_messages(sweep.STACK).values()):
        raise ValueError("Residual deliveries after checkpoint")
    sweep.compose("exec", "-T", "jobmanager", "flink", "cancel", job_id)
    sweep.wait_until(lambda: sweep.job(job_id)["state"] == "CANCELED")
    result["layout"] = verify_layout(root, mode != "control")
    logs = sweep.compose("logs", "--no-color", "--since", report["started_at"], "stream")
    result["stream_commit_retry_log_count"] = logs.count("Retrying stream commit after concurrent Gold update")
    result.update(run_id=report["run_id"], namespace=name, mode=mode, initial_sha256=checksum(initial))
    frozen(path/"summary.json", sweep.encode(result))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", required=True)
    parser.add_argument("--project", choices=(sweep.PROJECT,), required=True)
    parser.add_argument("--jar", required=True, type=Path)
    parser.add_argument("--fixture", type=Path, default=Path("data_artifacts/phase77/S.json"))
    parser.add_argument("--config", type=Path, default=Path("data_artifacts/phase77/pilot01/summary.json"))
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--modes", nargs="+", choices=MODES, default=MODES)
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()
    config = sweep.Config(**json.loads(args.config.read_bytes())["selected"])
    base, fresh, cutoff = fixtures(args.fixture)
    frozen(args.output/"base.json", sweep.encode(base))
    frozen(args.output/"fresh.json", sweep.encode(fresh))
    image = os.environ.get("PHASE7_APPS_IMAGE", "a2phase7-apps")
    context = {"commit": bench.command(["git", "rev-parse", "HEAD"]).strip(),
               "image": bench.command(["docker", "image", "inspect", "--format", "{{.Id}}", image]).strip(),
               "jar_sha256": sha256(args.jar.read_bytes()).hexdigest(), "config": config.overrides(),
               "cutoff": cutoff, "seed_real": 32, "fresh_real": 128, "controlled_per_partition": 2,
               "base_sha256": checksum(base), "fresh_sha256": checksum(fresh)}
    frozen(args.output/"context.json", sweep.encode(context))
    for mode in args.modes:
        try:
            run(args, config, mode, base, fresh, cutoff)
        except Exception as error:
            frozen(args.output/mode/"failure.json", sweep.encode({"type": type(error).__name__, "message": str(error)}))
            raise
    results = {mode: json.loads(file.read_bytes()) for mode in MODES
               if (file := args.output/mode/"summary.json").exists()}
    if "control" in results and "B3" in results:
        control, concurrent = results["control"], results["B3"]
        if control["initial_sha256"] != concurrent["initial_sha256"]:
            raise ValueError("Cannot pair different initial states")
        frozen(args.output/"pair.json", sweep.encode({
            "control_rate": control["rate"], "concurrent_rate": concurrent["rate"],
            "throughput_drop_pct": 100*(1-concurrent["rate"]/control["rate"]),
            "control_p95_ms": control["latency_ms"]["p95"],
            "concurrent_p95_ms": concurrent["latency_ms"]["p95"]}))


if __name__ == "__main__":
    main()
