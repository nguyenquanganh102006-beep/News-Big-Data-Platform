"""Interrupt one service on the isolated, idle a2phase7 development stack.

Run from the repository root with python -m phase7.fault_probe --fault taskmanager.
By default only check preconditions. Add --execute --isolated --output FILE to
publish synthetic articles and disrupt the selected service. Keep all volumes.
"""
import argparse
from datetime import datetime
import json
from pathlib import Path
import re
import time
from uuid import uuid4

from pymongo import MongoClient
from pymongo.errors import AutoReconnect
from pymongo.read_concern import ReadConcern

from phase7.system_benchmark import (
    COMPOSE, command, consistency, find_expected_revisions, http, mongo_head,
    now, publish_fixture, ready_messages,
)


FAULTS = ("taskmanager", "rabbitmq", "mongo", "namenode", "datanode1", "stream", "analytics")
STACK = ["docker", "compose", "-f", str(COMPOSE), "-p", "a2phase7", "--profile", "*"]
FLINK = "http://127.0.0.1:18081/jobs"
API = "http://127.0.0.1:18084"
MONGO = "mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2"
REQUIRED = {*FAULTS, "jobmanager", "analytics", "relay", "stream",
            "datanode1", "datanode2", "datanode3"}


def isolated_stack():
    rows = [json.loads(line) for line in command([*STACK, "ps", "--format", "json"]).splitlines()]
    live = {}
    for row in rows:
        service = row["Service"]
        if (row["Project"] != "a2phase7" or row["Name"] != f"a2phase7-{service}-1"
                or f"com.docker.compose.project.config_files={COMPOSE.resolve()}," not in row["Labels"] + ","
                or row["State"] != "running" or row["Health"] not in ("", "healthy")
                or not re.fullmatch(r"[a-f0-9]{12,64}", row["ID"])):
            raise RuntimeError(f"Unexpected container or unhealthy service: {service}")
        live[service] = row["ID"]
    if not REQUIRED <= live.keys() or live.keys() - REQUIRED - {"dashboard"}:
        raise RuntimeError("Require the isolated development stack without batch or collector")
    return live


def preflight(db):
    containers = isolated_stack()
    jobs = [job for job in http(FLINK + "/overview")[0]["jobs"]
            if job["state"] not in ("FAILED", "FINISHED", "CANCELED")]
    if (len(jobs) != 1 or jobs[0]["state"] != "RUNNING"
            or jobs[0]["name"] != "Phase 7 · RabbitMQ to A2 Silver and Gold"):
        raise RuntimeError("Expected exactly one active Phase 7 Flink job")
    job = jobs[0]["jid"]
    checkpoint = http(f"{FLINK}/{job}/checkpoints")[0]["latest"]["completed"]
    if not checkpoint or not checkpoint["external_path"].startswith(
            f"hdfs://namenode:8020/a2/flink/checkpoints/{job}/chk-"):
        raise RuntimeError("No completed Phase 7 HDFS checkpoint")
    if any(ready_messages(STACK).values()):
        raise RuntimeError("Queue must be idle")
    revision = mongo_head(db)
    if http(API + "/health")[0]["revision"] != revision:
        raise RuntimeError("Analytics must have caught up")
    return containers, dict(job=job, checkpoint=checkpoint["id"], revision=revision)


def fixture(run, count):
    stamp = now().isoformat()
    return [dict(source="vnexpress", pub_date=stamp, system_created_at=stamp,
                 title=f"Lịch triển lãm sách số {i}", description="Ngày hội đọc sách tại thư viện.",
                 content="Triển lãm giới thiệu nhiều sách mới cho học sinh.",
                 link=f"https://phase7.invalid/{run}/{i}.html") for i in range(count)]


def interrupt(service, container, report):
    if service not in FAULTS or not re.fullmatch(r"[a-f0-9]{12,64}", container):
        raise ValueError("Invalid disruption target")
    stop = ["kill", "--signal", "KILL"] if service == "taskmanager" else ["stop", "--time", "15"]
    report["interrupt_at"] = now().isoformat()
    started = time.monotonic()
    try:
        command(["docker", *stop, container])
        state = command(["docker", "inspect", "--format", "{{.State.Status}}", container]).strip()
        if state != "exited":
            raise RuntimeError(f"{service} did not stop ({state})")
        report["stopped_at"] = now().isoformat()
        time.sleep(4)
    finally:
        report["start_requested_at"] = now().isoformat()
        command(["docker", "start", container])
        report["start_command_seconds_since_interrupt"] = time.monotonic() - started
    return started


def wait_for_backlog(db, submission, before, timeout):
    deadline = time.monotonic() + timeout
    manifests = submission["manifests"]
    while time.monotonic() < deadline:
        if db.relay_receipts.count_documents({"_id": {"$in": manifests}}) == len(manifests):
            # A receipt is written only after all publisher confirms. Observe
            # ready deliveries quickly enough to fault during a small fixture.
            probe = ("from phase7.relay import connect_broker, QUEUE; c, ch = connect_broker(); "
                     "print(ch.queue_declare(queue=QUEUE, passive=True).method.message_count); c.close()")
            ready = int(command([*STACK, "exec", "-T", "relay", "python", "-c", probe]).strip())
            delta = mongo_head(db) - before
            # basic.get can hold the entire fixture unacknowledged. Use
            # confirmed minus committed as the conservative work backlog.
            # Unlike messages_ready this also counts in-flight processing.
            outstanding = len(submission["messages"]) - delta
            if outstanding < 2:
                raise RuntimeError("Backlog too small to inject fault, use a larger fixture")
            return dict(confirmed_manifests=len(manifests), ready=ready,
                        revision_delta=delta, confirmed_not_committed=outstanding)
        time.sleep(.2)
    raise TimeoutError("Relay did not confirm the fixture")


def observe_recovery(db, expected, report, started, timeout):
    pending, commits = set(expected), {}
    cursor = report["before"]["revision"]
    resumed = datetime.fromisoformat(report["start_requested_at"])
    job = report["before"]["job"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(.5)
        try:
            cursor = find_expected_revisions(db, cursor, pending, expected, commits)
            report["unobserved_ids"] = sorted(pending)
            if "rto_first_gold_observed_s" not in report:
                after = [datetime.fromisoformat(row["committed_at"]) for row in commits.values()
                         if datetime.fromisoformat(row["committed_at"]) >= resumed]
                if after:
                    report["rto_first_gold_observed_s"] = time.monotonic() - started
                    report["first_commit_after_start_s"] = (min(after) - resumed).total_seconds()
            if pending:
                continue
            if "rto_first_gold_observed_s" not in report:
                raise RuntimeError("No post-restart fixture commit, recovery not demonstrated")
            report.setdefault("rto_all_gold_observed_s", time.monotonic() - started)
            head = mongo_head(db)
            if http(API + "/health")[0]["revision"] != head:
                continue
            report.setdefault("rto_all_projected_s", time.monotonic() - started)
            check = http(f"{FLINK}/{job}/checkpoints")[0]["latest"]["completed"]
            latest = max(datetime.fromisoformat(v["committed_at"]) for v in commits.values())
            if not check or check["trigger_timestamp"] <= latest.timestamp() * 1000:
                continue
            report["checkpoint_after"] = check["id"]
            queue = ready_messages(STACK)
            if not any(queue.values()):
                report.update(queue_after=queue, rto_drained_s=time.monotonic() - started)
                break
        except (AutoReconnect, OSError) as exc:
            report["last_transient_error"] = type(exc).__name__
    else:
        raise TimeoutError("Missing commits, analytical projection, new checkpoint or queue drain")
    find_expected_revisions(db, cursor, pending, expected, commits)
    if mongo_head(db) - report["before"]["revision"] != len(expected):
        raise RuntimeError("Extra or missing Gold revisions")
    report.update(committed=len(commits), missing_confirmed_messages=len(pending),
                  rto_basis="Monotonic elapsed from stop request through first successful "
                            "observation, including hold, restart and polling. Upper bound.")


def verify_shards(db, submission):
    """Read every immutable ORC file through WebHDFS and verify lineage."""
    paths = list(submission["manifests"])
    expected = submission["messages"]
    catalog = {row["_id"]: row for row in db.catalog.find(
        {"_id": {"$in": list(expected.values())}}, {"silver_manifest": 1, "bronze_reference": 1})}
    links = {}
    for message, key in expected.items():
        row = catalog[key]
        path, index = row["bronze_reference"].rsplit("#", 1)
        if path not in paths:
            raise RuntimeError("Wrong Bronze provenance")
        links[message] = [key, path, int(index), row["silver_manifest"]]
    script = """
import json, sys
from phase7.relay import envelope
from phase7.storage import Medallion
store = Medallion()
links = json.load(sys.stdin)
bronze = {}
for message, (key, path, index, silver) in links.items():
    if path not in bronze:
        manifest = json.loads(store.hdfs.read(path))
        bronze[path] = manifest, store.rows(manifest)
    manifest, articles = bronze[path]
    item = envelope(articles[index], path, manifest, index)
    rows = [r for r in store.rows(json.loads(store.hdfs.read(silver))) if r["article_key"] == key]
    if (item['message_id'] != message or item['article_key'] != key or len(rows) != 1
            or rows[0]['article_key'] != key or rows[0]['message_id'] != message
            or rows[0]['bronze_reference'] != item['bronze_reference']):
        raise RuntimeError('Broken Silver lineage')
print(len(links))
"""
    verified = int(command([*STACK, "exec", "-T", "stream", "python", "-c", script],
                           stdin=json.dumps(links), timeout=120))
    if verified != len(expected):
        raise RuntimeError("Not all Bronze/Silver hashes verified")
    return verified


def run(db, containers, report, timeout):
    run_id, service = report["run_id"], report["fault"]
    rows = fixture(run_id, report["rows"])
    submission = publish_fixture(STACK, rows, run_id, timeout)
    expected = submission["messages"]
    if len(set(expected.values())) != len(rows):
        raise RuntimeError("Fixture identities collided")
    report["manifests"] = submission["manifests"]
    report["backlog_before"] = wait_for_backlog(db, submission, report["before"]["revision"], timeout)
    started = interrupt(service, containers[service], report)
    observe_recovery(db, expected, report, started, timeout)
    report["verified_orc_lineages"] = verify_shards(db, submission)
    report["consistency"] = consistency(db, API, set(expected.values()))
    if not report["consistency"]["equal"]:
        raise RuntimeError("Projection mismatch")
    # Health checks can lag a successful recovery by one probe interval.
    deadline = time.monotonic() + 30
    while True:
        try:
            recovered = isolated_stack()
            break
        except RuntimeError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)
    if recovered != containers:
        raise RuntimeError("Changed stack after restart")
    report["status"] = "passed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fault", required=True, choices=FAULTS)
    parser.add_argument("--rows", type=int, default=16)
    parser.add_argument("--timeout", type=int, default=240)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--isolated", action="store_true")
    args = parser.parse_args()
    if args.execute and not (args.isolated and args.output):
        parser.error("--execute requires --isolated and --output")
    if not 6 <= args.rows <= 100 or args.timeout < 30:
        parser.error("Use 6–100 rows and a timeout of at least 30 s")
    with MongoClient(MONGO, tz_aware=True, serverSelectionTimeoutMS=3000) as client:
        db = client.get_database("phase7_gold", read_concern=ReadConcern("majority"))
        containers, before = preflight(db)
        if not args.execute:
            print(json.dumps({"preflight_only": True, "before": before}))
            return
        report = dict(status="running", run_id=uuid4().hex, fault=args.fault, rows=args.rows,
                      before=before, started_at=now().isoformat())
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as out:
            try:
                run(db, containers, report, args.timeout)
            except BaseException as exc:
                report.update(status="failed", error=f"{type(exc).__name__}: {exc}")
                raise
            finally:
                report["finished_at"] = now().isoformat()
                json.dump(report, out, indent=2)
        print(args.output)


if __name__ == "__main__":
    main()
