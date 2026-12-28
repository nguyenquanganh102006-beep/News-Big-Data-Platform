"""B2 paced arrivals through normal Bronze, Relay, RabbitMQ and Flink.

The host launches one publisher inside the existing relay container. No AMQP
publication or service reconfiguration is performed by the driver. Ticks are
scheduled against a monotonic clock; the final partial tick is retained. Use
distinct offsets on a shared test database or start with an empty namespace.
"""
import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from threading import Event
import time
from uuid import uuid4

from pymongo import MongoClient
from pymongo.read_concern import ReadConcern

from phase7.system_benchmark import (
    COMPOSE, command, consistency, http, mongo_head, now, ready_messages, resource_summary,
    resources, summary,
)


PROJECT = "a2phase7-bench-sweep77"
STACK = ["docker", "compose", "-f", str(COMPOSE), "--project-name", PROJECT,
         "--profile", "stream", "--profile", "analytics"]
MONGO = "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2"
ANALYTICS = "http://127.0.0.1:18084"
FLINK = "http://127.0.0.1:18081"
RATES = (1000, 3000, 5000, 10000)
TICK = 5


def ticks(rate, seconds):
    """Emit elapsed second and count, rounding cumulative arrivals down once."""
    if rate not in RATES or seconds < 1 or rate * seconds < 3600:
        raise ValueError("Select a supported rate and a duration yielding at least one arrival")
    sent = 0
    for boundary in range(TICK, seconds + TICK, TICK):
        due = min(boundary, seconds)
        expected = rate * due // 3600
        yield due, expected - sent
        sent = expected


def select(rows, offset, count):
    from preprocessors.rss_generic import parse_rss_date

    if offset < 0 or count <= 0:
        raise ValueError("Invalid offset or count")
    unique = {}
    for row in rows:
        key = row["article_key"]
        if key not in unique:
            stamp = parse_rss_date(row["pub_date"])
            if not key or not stamp:
                raise ValueError("Invalid fixture identity or publication time")
            unique[key] = (stamp.date().isoformat(), row)
    if offset + count > len(unique):
        raise ValueError("Not enough distinct keys. Do not wrap or repeat this fixture.")
    return sorted(unique.values(), key=lambda pair: pair[0])[offset:offset + count]


def validate(args):
    if (not args.execute or args.project != PROJECT or args.database in {"admin", "config", "local", "phase7_gold"}
            or args.hdfs_root == "/a2" or not re.fullmatch("[a-zA-Z0-9_-]{1,63}", args.database)
            or not re.fullmatch("(/[a-zA-Z0-9_-]+)+", args.hdfs_root)):
        raise ValueError("Explicit isolated project, database and HDFS namespace required")


def publisher(args):
    """One long-lived process in the relay, preserving each UTC day boundary."""
    from phase7.relay import envelope
    from phase7.storage import Medallion
    from phase7.telemetry import ENABLED

    if (os.getenv("PHASE7_MONGO_DB") != args.database or os.getenv("PHASE7_HDFS_ROOT") != args.hdfs_root):
        raise ValueError("Relay namespace does not match")
    if ENABLED:
        with open("/proc/1/fd/2", "ab") as sink:
            os.dup2(sink.fileno(), 2)
    document = json.load(sys.stdin)
    rows = document["rows"]
    if len(rows) != args.seconds * args.rate // 3600:
        raise ValueError("Incorrect number of observations")
    storage = Medallion()
    start = time.monotonic()
    report = {"start": now().isoformat(), "bursts": []}
    index = 0
    try:
        for due, count in ticks(args.rate, args.seconds):
            groups = defaultdict(list)
            for day, row in rows[index:index+count]:
                groups[day].append(row)
            index += count
            time.sleep(max(0, start + due - time.monotonic()))
            for day, articles in groups.items():
                if datetime.fromisoformat(day).date().isoformat() != day:
                    raise ValueError("Invalid partition")
                began = time.monotonic() - start
                observation = f"{document['run_id']}-{due}"
                path = storage.publish("bronze", day, observation, articles)
                published = now().isoformat()
                elapsed = time.monotonic() - start
                manifest = json.loads(storage.hdfs.read(path))
                messages = [envelope(row, path, manifest, n)["message_id"] for n, row in enumerate(articles)]
                report["bursts"].append({
                    "due_s": due, "start_s": began, "elapsed_s": elapsed, "published": published,
                    "manifest": path, "sha256": manifest["sha256"], "ids": messages, "count": len(messages),
                })
    except Exception as exc:
        report["error"] = type(exc).__name__
    report["duration_s"] = time.monotonic() - start
    print(json.dumps(report), flush=True)


def publish_remote(args, rows, run_id):
    result = command([
        *STACK, "exec", "-T", "relay", "python", "-m", "phase7.profile_arrivals",
        "--publisher", "--execute", "--project", args.project, "--database", args.database,
        "--hdfs-root", args.hdfs_root, "--rate", str(args.rate), "--seconds", str(args.seconds),
    ], stdin=json.dumps({"rows": rows, "run_id": run_id}), timeout=args.seconds + args.timeout)
    return json.loads(result.splitlines()[-1])


def trend(bursts, commits):
    """Backlog immediately after publication, including Bronze not yet relayed."""
    times = sorted(datetime.fromisoformat(c["committed_at"]) for c in commits.values())
    series, total = [], 0
    for burst in bursts:
        total += burst["count"]
        timestamp = datetime.fromisoformat(burst["published"])
        series.append({"elapsed_s": burst["elapsed_s"], "published": total,
                       "uncommitted": total - bisect_right(times, timestamp)})
    if not series:
        return {"series": [], "slope_per_second": None}
    center = sum(point["elapsed_s"] for point in series) / len(series)
    variance = sum((point["elapsed_s"] - center) ** 2 for point in series)
    slope = sum((point["elapsed_s"] - center) * point["uncommitted"] for point in series)
    return {"series": series, "slope_per_second": slope / variance if variance else None,
            "peak_after_burst": max(point["uncommitted"] for point in series)}


def coverage(db, bursts, keys):
    receipts = {row["_id"]: row["sha256"] for row in db.relay_receipts.find(
        {"_id": {"$in": [b["manifest"] for b in bursts]}}, {"sha256": 1})}
    catalog = list(db.catalog.find({"_id": {"$in": keys}}, {
        "bronze_reference": 1, "silver_manifest": 1, "late_arrival": 1, "accident_label": 1}))
    expected = [b["manifest"] + "#" + str(i) for b in bursts for i in range(b["count"])]
    refs = dict(zip(keys, expected))
    return {
        "confirmed_manifests": sum(receipts.get(b["manifest"]) == b["sha256"] for b in bursts),
        "catalog_keys": len(catalog),
        "provenance_matches": sum(r.get("bronze_reference") == refs.get(r["_id"]) and
                                  bool(r.get("silver_manifest")) for r in catalog),
        "late": sum(bool(r.get("late_arrival")) for r in catalog),
        "labels": dict(Counter(r.get("accident_label", "unknown") for r in catalog)),
    }


def guard_stack(args):
    for service, private, public in (("mongo", 27017, 27027), ("analytics", 8084, 18084),
                                     ("jobmanager", 8081, 18081)):
        if command([*STACK, "port", service, str(private)]).strip() != f"127.0.0.1:{public}":
            raise RuntimeError("Unexpected project port binding")
    for service in ("stream", "analytics"):
        command([*STACK, "exec", "-T", service, "python", "-c",
                 "import os,sys; sys.exit(sys.argv[1:] != [os.getenv('PHASE7_MONGO_DB'),"
                 "os.getenv('PHASE7_HDFS_ROOT')])", args.database, args.hdfs_root])
    running = [j["jid"] for j in http(FLINK + "/jobs/overview")[0]["jobs"] if j["state"] == "RUNNING"]
    if len(running) != 1:
        raise RuntimeError("Expected one running Flink job")
    return running[0]


def watch(args, db, rows, result, pool):
    keys = [row["article_key"] for _, row in rows]
    cursor = result["before_revision"] = mongo_head(db)
    if db.catalog.find_one({"_id": {"$in": keys}}, {"_id": 1}):
        raise ValueError("Input keys already present, choose unused offset or clean namespace")
    if http(ANALYTICS + "/health")[0]["revision"] != cursor or any(ready_messages(STACK).values()):
        raise RuntimeError("Expected a synchronized projection and a drained queue")
    samples = result["projection"] = []
    commits, duplicates = {}, 0
    future = pool.submit(publish_remote, args, rows, result["run_id"])
    arrivals, bursts, deadline = {}, None, None
    while True:
        if bursts is None and future.done():
            submission = future.result()
            bursts = submission["bursts"]
            if submission.get("error"):
                result["errors"]["publisher"] = 1
                result["publish_error"] = submission["error"]
            arrivals = {mid: datetime.fromisoformat(b["published"]) for b in bursts for mid in b["ids"]}
            result["publisher"] = {
                "start": submission["start"], "duration_s": submission["duration_s"],
                "actual_per_hour": len(arrivals) * 3600 / submission["duration_s"],
                "bursts": [{k: v for k, v in b.items() if k not in ("ids", "manifest")} for b in bursts],
                "schedule_lag_ms": summary([1000 * (b["start_s"] - b["due_s"]) for b in bursts]),
            }
            deadline = time.monotonic() + args.timeout
        if bursts is not None:
            for item in db.revisions.find({"_id": {"$gt": cursor}},
                    {"operation_id": 1, "committed_at": 1}).sort("_id", 1):
                cursor = item["_id"]
                kind, _, tail = item["operation_id"].partition("-")
                mid = tail.partition("-")[0]
                if kind == "stream" and mid in arrivals:
                    if mid in commits:
                        duplicates += 1
                    else:
                        commits[mid] = {"revision": cursor, "committed_at": item["committed_at"].isoformat()}
        try:
            revision = http(ANALYTICS + "/health")[0]["revision"]
            samples.append({"at": now().isoformat(), "revision": revision, "head": mongo_head(db)})
        except (OSError, ValueError):
            result["errors"]["projection"] += 1
            revision = -1
        if deadline is not None:
            if len(arrivals) == len(commits) and revision == cursor and not any(ready_messages(STACK).values()):
                result["drained_at"] = now().isoformat()
                break
            if time.monotonic() > deadline:
                result["errors"]["drain_timeout"] += 1
                break
        time.sleep(.5)
    result["coverage"] = coverage(db, bursts, keys)
    result["backlog"] = trend(bursts, commits)
    result["expected"] = len(rows)
    result["published"] = len(arrivals)
    result["committed"] = len(commits)
    result["duplicate_commits"] = duplicates
    result["missing"] = len(rows) - len(commits)
    for mid, item in commits.items():
        item["published_at"] = arrivals[mid].isoformat()
        item["lag_ms"] = 1000 * (datetime.fromisoformat(item["committed_at"]) - arrivals[mid]).total_seconds()
    result["commit_timing"] = list(commits.values())
    result["commit_lag_ms"] = summary([c["lag_ms"] for c in commits.values()])
    if not result.get("drained_at") or not arrivals:
        raise RuntimeError("No durable drain")
    result["drain_after_last_publish_s"] = (
        datetime.fromisoformat(result["drained_at"]) - max(arrivals.values())).total_seconds()
    check = result["consistency"] = consistency(db, ANALYTICS, set(keys))
    check["checked_memberships"] = list(check["checked_memberships"].values())
    if (not check["equal"] or duplicates or result["missing"]
            or result["coverage"]["confirmed_manifests"] != len(bursts)
            or result["coverage"]["provenance_matches"] != len(rows)):
        raise ValueError("Divergent arrival or projection results")
    checkpoint_url = f"{FLINK}/jobs/{result['job_id']}/checkpoints"
    last_ms = max(datetime.fromisoformat(r["committed_at"]).timestamp() for r in commits.values()) * 1000
    until = time.monotonic() + 60
    while time.monotonic() < until:
        cp = http(checkpoint_url)[0]
        completed = cp["latest"].get("completed")
        if completed and completed["trigger_timestamp"] > last_ms:
            result["checkpoint"] = {"id": completed["id"], "counts": cp["counts"]}
            return
        time.sleep(1)
    raise TimeoutError("No completed checkpoint after last commit")


def run(args):
    path = Path(f"data_artifacts/phase77/{args.fixture}.json") if args.fixture in ("S", "M") else Path(args.fixture)
    data = path.read_bytes()
    rows = select(json.loads(data), args.offset, args.rate * args.seconds // 3600)
    result = dict(run_id=uuid4().hex, status="failed", started_at=now().isoformat(),
                  project=args.project, database=args.database, hdfs_root=args.hdfs_root,
                  rate_per_hour=args.rate, seconds=args.seconds, tick_seconds=TICK, offset=args.offset,
                  input_sha256=sha256(data).hexdigest(), selection_sha256=sha256(json.dumps(
                      [r for _, r in rows], sort_keys=True, ensure_ascii=False).encode()).hexdigest(),
                  errors=Counter(), containers_and_queue=[])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf8") as out:
        try:
            result["job_id"] = guard_stack(args)
            with MongoClient(MONGO, tz_aware=True, serverSelectionTimeoutMS=5000) as client:
                db = client.get_database(args.database, read_concern=ReadConcern("majority"))
                with ThreadPoolExecutor(max_workers=2) as pool:
                    stop = Event()
                    samples = result["containers_and_queue"]
                    resource_job = pool.submit(resources, STACK, stop, 5, samples)
                    try:
                        watch(args, db, rows, result, pool)
                    finally:
                        stop.set()
                        resource_job.result()
                result["resources"] = resource_summary(samples)
                result["errors"]["resource_samples"] = sum(
                    int(any(k.endswith("_error") for k in row)) for row in samples)
                result["status"] = "passed"
        except Exception as exc:
            result["errors"][type(exc).__name__] += 1
            raise
        finally:
            result["finished_at"] = now().isoformat()
            json.dump(result, out, indent=2, allow_nan=False)
            out.write("\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, choices=[PROJECT])
    parser.add_argument("--database", required=True)
    parser.add_argument("--hdfs-root", required=True)
    parser.add_argument("--rate", required=True, type=int, choices=RATES)
    parser.add_argument("--seconds", required=True, type=int)
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--fixture", default="S")
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--execute", required=True, action="store_true")
    parser.add_argument("--publisher", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    validate(args)
    next(ticks(args.rate, args.seconds))
    if args.publisher:
        publisher(args)
    elif args.output and args.timeout > 0:
        run(args)
    else:
        parser.error("Provide a new --output and positive --timeout")


if __name__ == "__main__":
    main()
