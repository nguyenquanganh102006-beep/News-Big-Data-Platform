"""Collect real end-to-end Phase 7 metrics against a running Compose stack."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import argparse
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Event
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

from pymongo import MongoClient
from pymongo.read_concern import ReadConcern


QUEUE = "a2.phase7.articles"
COMPOSE = Path("infra/phase7/compose.yaml")


def now():
    return datetime.now(timezone.utc)


def percentile(values, value):
    """Linear percentile within observed samples only."""
    ordered = sorted(values)
    if not ordered:
        return None
    offset = (len(ordered) - 1) * value
    low, high = math.floor(offset), math.ceil(offset)
    return ordered[low] + (ordered[high] - ordered[low]) * (offset - low)


def summary(values):
    return {
        "samples": len(values),
        "p50": percentile(values, .50),
        "p95": percentile(values, .95),
        "p99": percentile(values, .99) if len(values) >= 1000 else None,
        "max": max(values) if values else None,
    }


def _docker_bytes(text):
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([A-Za-z]+)\s*", text)
    if not match:
        raise ValueError(f"Unrecognized Docker size: {text}")
    number, suffix = match.groups()
    scales = {"B": 1, "kB": 1000, "KB": 1000, "MB": 10**6, "GB": 10**9, "TB": 10**12,
              "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "TiB": 2**40}
    return round(float(number) * scales[suffix])


def resource_summary(samples):
    memory, cpu, queues = [], [], []
    for sample in samples:
        if records := sample.get("containers"):
            memory.append(sum(_docker_bytes(row["MemUsage"].split("/")[0]) for row in records))
            cpu.append(sum(float(row["CPUPerc"].rstrip("%")) / 100 for row in records))
        if queue := sample.get("queue"):
            queues.append(queue["ready"] + queue["unacked"])
    return {
        "containers": "Docker stats working-set memory and CPU percent, simultaneous per sample",
        "memory_bytes": summary(memory),
        "cpu_cores": summary(cpu),
        "backlog_messages": summary(queues),
    }


def command(arguments, *, stdin=None, timeout=60):
    result = subprocess.run(
        arguments, input=stdin, capture_output=True, text=True, encoding="utf-8",
        errors="replace", timeout=timeout,
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip() or "Docker command failed")
    return result.stdout


def http(url, body=None):
    started = time.perf_counter()
    request = url if body is None else Request(
        url, json.dumps(body).encode("utf-8"), {"Content-Type": "application/json"}
    )
    with urlopen(request, timeout=10) as response:
        payload = json.load(response)
    return payload, (time.perf_counter() - started) * 1000


def mongo_head(db):
    head = db.head.find_one({"_id": "gold"}, {"revision": 1})
    if head is None:
        raise RuntimeError("Gold is not initialized")
    return head["revision"]


def publish(run_id, rows):
    """Execute inside the relay container to reach HDFS DataNode endpoints."""
    from phase7.telemetry import ENABLED
    if ENABLED:
        # docker exec stderr isn't included in service logs.
        with open('/proc/1/fd/2', 'ab') as sink:
            os.dup2(sink.fileno(), 2)
    from phase7.relay import envelope, normalized_bronze
    from phase7.storage import Medallion
    from preprocessors.rss_generic import parse_rss_date

    if not re.fullmatch(r"[0-9a-f]{32}", run_id):
        raise ValueError("Invalid benchmark observation ID")
    if not isinstance(rows, list) or not rows or any(not isinstance(row, dict) for row in rows):
        raise ValueError("Fixture must be a nonempty list of Bronze article objects")
    partitions = defaultdict(list)
    for row in rows:
        article = normalized_bronze(row)
        stamp = parse_rss_date(article["pub_date"])
        if not stamp or not article["article_key"]:
            raise ValueError("Fixture requires an identifiable article with a publication timestamp")
        partitions[stamp.astimezone(timezone.utc).date().isoformat()].append(row)
    storage = Medallion()
    started = now()
    paths, messages = [], []
    for day, articles in sorted(partitions.items()):
        path = storage.publish("bronze", day, run_id, articles)
        paths.append(path)
        manifest = json.loads(storage.hdfs.read(path))
        messages.extend(envelope(row, path, manifest, ordinal) for ordinal, row in enumerate(articles))
    committed = now()
    return {
        "manifests": paths,
        "started": started.isoformat(),
        "published": committed.isoformat(),
        "messages": {item["message_id"]: item["article_key"] for item in messages},
    }


def ready_messages(compose):
    # rabbitmqctl reports both ready and assigned deliveries. Queue declaration
    # alone would undercount a running Flink worker.
    lines = command([*compose, "exec", "-T", "rabbitmq", "rabbitmqctl", "-q", "list_queues",
                     "name", "messages_ready", "messages_unacknowledged"], timeout=20)
    for line in lines.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[0] == QUEUE:
            return {"ready": int(parts[1]), "unacked": int(parts[2])}
    raise RuntimeError(f"Queue {QUEUE} has not been created")


def containers(compose):
    # Compose ps may omit one-off "run --rm" workers. Discover the project
    # from the running relay and sample every live container in that project.
    relay = command([*compose, "ps", "-q", "relay"]).strip()
    if not re.fullmatch(r"[0-9a-f]{12,64}", relay):
        raise RuntimeError("Expected one live relay")
    project = command(["docker", "inspect", "--format",
                       '{{index .Config.Labels "com.docker.compose.project"}}', relay]).strip()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", project):
        raise RuntimeError("Missing project label")
    return command(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}"]).split()


def resources(compose, stop, sample_every, records):
    while not stop.is_set():
        # Include short-lived compose run workers that start after the stream.
        ids = containers(compose)
        if not ids:
            raise RuntimeError("No live Compose containers")
        timestamp = now().isoformat()
        sample = {"sampled_at": timestamp}
        jobs = {
            "containers": lambda: [json.loads(line) for line in command(
                ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                timeout=20).splitlines()],
            "queue": lambda: ready_messages(compose),
        }
        with ThreadPoolExecutor(max_workers=2) as pool:
            pending = {name: pool.submit(probe) for name, probe in jobs.items()}
            for name, future in pending.items():
                try:
                    sample[name] = future.result()
                except (RuntimeError, ValueError, subprocess.TimeoutExpired) as error:
                    sample[name + "_error"] = str(error)
        records.append(sample)
        stop.wait(sample_every)


def find_expected_revisions(db, cursor, pending, published, commits):
    for row in db.revisions.find(
        {"_id": {"$gt": cursor}}, {"_id": 1, "operation_id": 1, "committed_at": 1}
    ).sort("_id", 1):
        cursor = row["_id"]
        prefix, separator, rest = row["operation_id"].partition("-")
        message_id = rest.partition("-")[0]
        if prefix == "stream" and separator and message_id in published:
            if message_id in commits:
                raise RuntimeError("Repeated Gold commit for one stream message")
            commits[message_id] = {
                "revision": cursor, "committed_at": row["committed_at"].isoformat(),
                "article_key": published[message_id],
            }
            pending.remove(message_id)
    return cursor


def consistency(db, analytics, keys):
    for _ in range(5):
        before = mongo_head(db)
        overview, elapsed = http(analytics + "/analytics/Q1", {})
        counts = {
            "events": db.events.count_documents({}),
            "articles": db.articles.count_documents({}),
        }
        catalog = db.catalog.count_documents({"_id": {"$in": sorted(keys)}})
        affected_events = db.links.distinct("event_id", {"_id": {"$in": sorted(keys)}})
        same_revision = before == overview["revision"]
        memberships = {}
        # Check bounded detail queries outside the measured workload. Report
        # the coverage so a count match is not mistaken for complete parity.
        for event_id in sorted(affected_events)[:20]:
            detail, _ = http(analytics + "/analytics/Q8", {"event_id": event_id})
            mongo_members = sorted(db.links.distinct("_id", {"event_id": event_id}))
            duck_members = sorted(row["article_key"] for item in detail["result"] for row in item["members"])
            same_revision &= detail["revision"] == before
            memberships[event_id] = {
                "mongo_members": len(mongo_members), "duckdb_members": len(duck_members),
                "equal": mongo_members == duck_members,
            }
        after = mongo_head(db)
        if same_revision and before == after:
            observed = {key: overview["result"][0][key] for key in counts}
            return {
                "revision": after, "mongo": counts, "duckdb": observed,
                "expected_catalog_keys": len(keys), "seen_catalog_keys": catalog,
                "affected_event_count": len(affected_events), "checked_memberships": memberships,
                "equal": counts == observed and len(keys) == catalog
                         and all(row["equal"] for row in memberships.values()),
                "verification_query_ms": elapsed,
            }
        time.sleep(0.5)
    raise RuntimeError("MongoDB and DuckDB did not offer a common stable revision")


def storage_usage(url, db, hdfs_root, compose):
    request = urlencode({"op": "GETCONTENTSUMMARY", "user.name": "root"})
    metadata, _ = http(url.rstrip("/") + "/webhdfs/v1" + hdfs_root + "?" + request)
    stats = db.command("dbStats")
    duckdb_bytes = command([*compose, "exec", "-T", "analytics", "python", "-c",
        "from pathlib import Path; import os; p = Path(os.environ['PHASE7_ANALYTICS_PATH']); "
        "print(sum(f.stat().st_size for f in p.parent.glob(p.name+'*') if f.is_file()))",
    ], timeout=20)
    return {
        "hdfs_content_summary": metadata["ContentSummary"],
        "mongo_data_bytes": stats["dataSize"],
        "mongo_storage_bytes": stats["storageSize"],
        "mongo_index_bytes": stats["indexSize"],
        "duckdb_file_bytes": int(duckdb_bytes.strip()),
    }


def timed_batch(compose, timeout):
    started = now()
    trace = command([*compose, "run", "--rm", "-T", "batch", "--cutoff", started.isoformat(),
                     "--no-enrich"], timeout=timeout).strip().splitlines()
    return {"status": "command_finished", "command_started": started.isoformat(),
            "command_finished": now().isoformat(), "output": trace[-1] if trace else None}


def measure(args):
    if args.recovery and (not args.project or not args.project.startswith("a2phase7-bench-")):
        raise ValueError("Recovery requires an isolated a2phase7-bench-* Compose project")
    if args.output.exists():
        raise FileExistsError(args.output)
    fixture = json.loads(args.fixture.read_bytes())
    if not isinstance(fixture, list) or not fixture or any(not isinstance(row, dict) for row in fixture):
        raise ValueError("Fixture must contain Bronze article rows")
    run_id = uuid4().hex
    fixture_bytes = args.fixture.read_bytes()
    from hashlib import sha256

    report = {
        "version": 1, "run_id": run_id, "started_at": now().isoformat(),
        "fixture": str(args.fixture.name), "fixture_sha256": sha256(fixture_bytes).hexdigest(),
        "fixture_rows": len(fixture), "profile": args.profile, "status": "running",
        "containers_and_queue": [],
        "recovery": {"status": "requested" if args.recovery else "not_run"},
        "batch": {"status": "requested" if args.concurrent_batch else "not_run"},
    }
    compose = ["docker", "compose", "-f", str(args.compose)]
    if args.project:
        compose += ["--project-name", args.project]
    compose += ["--profile", "stream", "--profile", "analytics", "--profile", "batch"]
    stop = Event()
    try:
        with MongoClient(args.mongo, tz_aware=True, serverSelectionTimeoutMS=5000) as client:
            db = client.get_database(args.database, read_concern=ReadConcern("majority"))
            before = mongo_head(db)
            report["before_revision"] = before
            health, _ = http(args.analytics + "/health")
            if health["revision"] != before or health["revision_gap"]:
                raise RuntimeError("Benchmark requires a synchronized starting snapshot")
            baseline_queue = ready_messages(compose)
            if baseline_queue["ready"] or baseline_queue["unacked"]:
                raise RuntimeError("Benchmark requires an empty target queue at start")
            report["initial_queue"] = baseline_queue
            report["disk_before"] = storage_usage(args.namenode, db, args.hdfs_root, compose)
            with ThreadPoolExecutor(max_workers=4) as pool:
                resource_job = pool.submit(resources, compose, stop, args.sample_interval,
                                           report["containers_and_queue"])
                try:
                    recorded = _measure_fixture(pool, compose, db, before, fixture, run_id, args, report)
                finally:
                    stop.set()
                    resource_job.result()
            report["resources"] = resource_summary(report["containers_and_queue"])
            report["disk_after"] = storage_usage(args.namenode, db, args.hdfs_root, compose)
            report["consistency"] = consistency(db, args.analytics, set(recorded.values()))
            report["status"] = "passed" if report["consistency"]["equal"] else "failed"
            if report["status"] != "passed":
                raise RuntimeError("Live analytical projection disagrees with MongoDB")
    except Exception as error:
        report["status"] = "failed"
        report["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        report["finished_at"] = now().isoformat()
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as out:
            json.dump(report, out, ensure_ascii=False, indent=2)
            out.write("\n")


def publish_fixture(compose, fixture, run_id, timeout):
    helper = f"/tmp/system-benchmark-{run_id}.py"
    source = Path(__file__).resolve().relative_to(Path.cwd().resolve())
    command([*compose, "cp", str(source), f"relay:{helper}"])
    try:
        output = command([*compose, "exec", "-T", "relay", "python", helper,
                          "publish", "--run-id", run_id], stdin=json.dumps(fixture), timeout=timeout)
    finally:
        command([*compose, "exec", "-T", "relay", "rm", "-f", helper])
    return json.loads(output.splitlines()[-1])


def submit(compose, fixture, run_id, args):
    if not args.recovery:
        return publish_fixture(compose, fixture, run_id, args.timeout), None
    outage = now()
    command([*compose, "stop", "-t", "10", "taskmanager"])
    try:
        published = publish_fixture(compose, fixture, run_id, args.timeout)
        deadline = time.monotonic() + args.timeout
        while time.monotonic() < deadline:
            queue = ready_messages(compose)
            if queue["ready"] > 0:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError("No backlog was observed during the TaskManager outage")
    finally:
        started = now()
        command([*compose, "start", "taskmanager"])
    evidence = {"outage_started": outage.isoformat(), "restart_started": started.isoformat(),
                "command_finished": now().isoformat(), "ready_during_outage": queue["ready"]}
    return published, evidence


def _measure_fixture(pool, compose, db, cursor, fixture, run_id, args, report):
    size = args.burst_size or len(fixture)
    started_mono = time.monotonic()
    published, recovery = submit(compose, fixture[:size], run_id, args)
    report["submission"] = published
    started = datetime.fromisoformat(published["started"])
    expected = published["messages"]
    arrivals = dict.fromkeys(expected, started)
    report["bursts"] = [{"rows": len(expected), "started": published["started"]}]
    offset = size
    pending = set(expected)
    commits, visible, query_ms = {}, {}, []
    batch = None
    if args.concurrent_batch:
        batch = pool.submit(timed_batch, compose, args.timeout)
    last_queue_empty = None
    while time.monotonic() - started_mono < args.timeout:
        if offset < len(fixture) and time.monotonic() >= started_mono + len(report["bursts"]) * args.interval:
            part = publish_fixture(compose, fixture[offset:offset+size], uuid4().hex, args.timeout)
            arrivals.update(dict.fromkeys(part["messages"], datetime.fromisoformat(part["started"])))
            expected.update(part["messages"])
            pending.update(part["messages"])
            published["manifests"].extend(part["manifests"])
            published["published"] = part["published"]
            report["bursts"].append({"rows": len(part["messages"]), "started": part["started"]})
            offset += size
        cursor = find_expected_revisions(db, cursor, pending, expected, commits)
        try:
            overview, delay_ms = http(args.analytics + "/analytics/overview")
            query_ms.append(delay_ms)
            observed = now()
            for message_id, row in commits.items():
                if row["revision"] <= overview["revision"]:
                    visible.setdefault(message_id, observed.isoformat())
        except (OSError, ValueError) as error:
            report.setdefault("http_errors", []).append({"time": now().isoformat(), "type": type(error).__name__})
        if offset >= len(fixture) and not pending and len(visible) == len(expected):
            queue = ready_messages(compose)
            if not queue["ready"] and not queue["unacked"]:
                last_queue_empty = now()
                break
        time.sleep(args.poll_interval)
    report["stream"] = {
        "expected": len(expected), "committed": len(commits), "analytics_visible": len(visible),
        "missing_message_ids": sorted(pending),
        "commits": commits, "first_observed_analytics": visible,
        "dashboard_ms": summary(query_ms),
    }
    if commits:
        timestamps = {mid: datetime.fromisoformat(row["committed_at"]) for mid, row in commits.items()}
        seconds = (max(timestamps.values()) - started).total_seconds()
        report["stream"].update(
            committed_per_second=len(commits) / seconds if seconds > 0 else None,
            bronze_to_gold_ms=summary([(stamp - arrivals[mid]).total_seconds() * 1000
                                       for mid, stamp in timestamps.items()]),
            gold_to_analytics_ms=summary([
                (datetime.fromisoformat(stamp)-timestamps[mid]).total_seconds() * 1000
                for mid, stamp in visible.items()]),
            bronze_to_analytics_ms=summary([
                (datetime.fromisoformat(stamp)-arrivals[mid]).total_seconds() * 1000
                for mid, stamp in visible.items()]),
        )
    if batch is not None:
        report["batch"] = batch.result(timeout=args.timeout)
        began = datetime.fromisoformat(report["batch"]["command_started"])
        ended = datetime.fromisoformat(report["batch"]["command_finished"])
        report["batch"]["stream_commits_during_command"] = sum(
            began <= datetime.fromisoformat(row["committed_at"]) <= ended for row in commits.values()
        )
        if not report["batch"]["stream_commits_during_command"]:
            raise RuntimeError("Profile C did not observe a stream commit during the batch command")
    if recovery is not None:
        evidence = recovery
        restarted = datetime.fromisoformat(evidence["restart_started"])
        after_restart = [datetime.fromisoformat(row["committed_at"]) for row in commits.values()
                         if datetime.fromisoformat(row["committed_at"]) >= restarted]
        report["recovery"] = {**evidence, "status": "observed" if after_restart else "no_post_restart_commit",
                              "first_commit_seconds": (min(after_restart) - restarted).total_seconds()
                              if after_restart else None, "missing_messages": len(pending)}
    if last_queue_empty is None:
        raise TimeoutError("Fixture commits, projection visibility or backlog did not finish")
    report["backlog"] = {"empty_observed_at": last_queue_empty.isoformat(),
                         "submission_to_empty_seconds": (last_queue_empty - started).total_seconds()}
    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    publ = modes.add_parser("publish")
    publ.add_argument("--run-id", required=True)
    run = modes.add_parser("measure")
    run.add_argument("--fixture", type=Path, required=True)
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--compose", type=Path, default=COMPOSE)
    run.add_argument("--project")
    run.add_argument("--profile", choices=("B", "C"), default="B")
    run.add_argument("--mongo", default=os.getenv("PHASE7_MONGO_URI",
        "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2"))
    run.add_argument("--database", default=os.getenv("PHASE7_MONGO_DB", "phase7_gold"))
    run.add_argument("--analytics", default="http://127.0.0.1:18084")
    run.add_argument("--namenode", default="http://127.0.0.1:19877")
    run.add_argument("--hdfs-root", default="/a2")
    run.add_argument("--timeout", type=float, default=180)
    run.add_argument("--sample-interval", type=float, default=5)
    run.add_argument("--poll-interval", type=float, default=0.5)
    run.add_argument("--concurrent-batch", action="store_true")
    run.add_argument("--burst-size", type=int, default=0)
    run.add_argument("--interval", type=float, default=5)
    run.add_argument("--recovery", action="store_true")
    args = parser.parse_args()
    if args.mode == "publish":
        print(json.dumps(publish(args.run_id, json.load(sys.stdin))))
    else:
        if min(args.timeout, args.sample_interval, args.poll_interval) <= 0:
            parser.error("Intervals must be positive")
        if args.concurrent_batch != (args.profile == "C"):
            parser.error("Profile C requires --concurrent-batch")
        if args.burst_size < 0 or args.interval <= 0 or (args.recovery and args.burst_size):
            parser.error("Use positive burst sizes and intervals without recovery mode")
        measure(args)
        print(args.output)


if __name__ == "__main__":
    main()
