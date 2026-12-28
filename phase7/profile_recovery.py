"""B6. Exercise one fault at a time on the dedicated, already running fault77 stack.

Start a clean project with PHASE7_ENRICH=0, PHASE77_PROFILE=1 and the batched job.
This command never provisions services or deletes volumes. By default it only
validates the project. Use --execute --isolated --output FILE to inject faults.
"""
import argparse
from datetime import datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

from pymongo import MongoClient
from pymongo.errors import AutoReconnect
from pymongo.read_concern import ReadConcern

from phase7.fault_probe import API, FLINK, MONGO, REQUIRED, interrupt
from phase7.profile_fixtures import S_SHA
from phase7.profile_oracle import encoded, extract
from phase7.relay import envelope, normalized_bronze
from phase7.system_benchmark import (
    COMPOSE, command, consistency, find_expected_revisions, http, mongo_head,
    now, publish_fixture, ready_messages,
)

PROJECT = "a2phase7-bench-fault77"
STACK = ["docker", "compose", "-f", str(COMPOSE), "-p", PROJECT, "--profile", "*"]
FAULTS = ("rabbitmq", "taskmanager", "stream", "mongo", "analytics", "datanode1")
VOLUMES = {"mongo": "mongo", "rabbitmq": "broker", "stream": "models", "analytics": "analytics",
           **{service: service for service in ("namenode", "datanode1", "datanode2", "datanode3")}}


def validate_mounts(service, mounts):
    names = {m["Name"] for m in mounts if m["Type"] == "volume"}
    if service in VOLUMES and PROJECT + "_" + VOLUMES[service] not in names:
        raise RuntimeError("Missing project-specific persistent storage")
    # The upstream Hadoop and Mongo images create auxiliary anonymous volumes.
    for name in names:
        if not name.startswith(PROJECT + "_") and not re.fullmatch(r"[a-f0-9]{64}", name):
            raise RuntimeError("Foreign named volume")
    if any(m["Type"] == "bind" and m["RW"] for m in mounts):
        raise RuntimeError("Writable host mounts are forbidden")


def fixture(path, fault, attempt=0):
    """Real reports with isolated URLs and clocks, never a throughput fixture."""
    payload = path.read_bytes()
    if sha256(payload).hexdigest() != S_SHA:
        raise ValueError("Expected frozen Phase 7 S")
    source = sorted(json.loads(payload), key=lambda r: (r["pub_date"], r["article_key"]))
    # Two actual accident reports from the pilot. Re-observe the linked report
    # at the end of the backlog and after restart under new publisher URLs.
    ordinary = [i for i in range(525, 557) if i not in (541, 550)]
    indexes = [550, 541, *ordinary, 550, 550]
    day = timedelta(days=FAULTS.index(fault) + attempt * 7)
    start = datetime.fromisoformat(source[550]["pub_date"]) + day
    result = []
    for index, original in enumerate(indexes):
        row = dict(source[original])
        suffix = f"-{attempt}" if attempt else ""
        row["link"] = f"https://phase77.invalid/{fault}{suffix}/{index}.html"
        row["pub_date"] = (start + timedelta(minutes=index)).isoformat()
        row["system_created_at"] = (start + timedelta(hours=2, minutes=index)).isoformat()
        result.append(normalized_bronze(row))
    return result


def isolated(project):
    if project != PROJECT:
        raise ValueError("Only the dedicated fault77 Compose project is allowed")
    containers = {}
    for line in command([*STACK, "ps", "--format", "json"]).splitlines():
        row = json.loads(line)
        service = row["Service"]
        if (service in containers or row["Project"] != PROJECT
                or row["Name"] != f"{PROJECT}-{service}-1"
                or f"com.docker.compose.project.config_files={COMPOSE.resolve()}," not in row["Labels"] + ","
                or row["State"] != "running" or row["Health"] not in ("", "healthy")
                or not re.fullmatch(r"[a-f0-9]{12,64}", row["ID"])):
            raise RuntimeError(f"Unexpected or unhealthy container for {service}")
        containers[service] = row["ID"]
    if set(containers) != REQUIRED:
        raise RuntimeError("Expected a dedicated idle stack without other writers")
    for name, internal, port in (("jobmanager", 8081, 18081), ("analytics", 8084, 18084),
                                 ("mongo", 27017, 27027)):
        if command([*STACK, "port", name, str(internal)]).strip() != f"127.0.0.1:{port}":
            raise RuntimeError("Unexpected host binding")
    config = {}
    for item in json.loads(command(["docker", "inspect", *containers.values()])):
        service = item["Config"]["Labels"]["com.docker.compose.service"]
        validate_mounts(service, item["Mounts"])
        if service in ("stream", "analytics", "relay", "taskmanager"):
            env = dict(entry.split("=", 1) for entry in item["Config"]["Env"] if "=" in entry)
            config[service] = {k: v for k, v in env.items() if k in (
                "PHASE7_MONGO_DB", "PHASE7_HDFS_ROOT", "PHASE7_ENRICH", "PHASE77_PROFILE",
                "PHASE77_WORKERS", "PHASE77_BATCH_SIZE", "PHASE77_FLUSH_MS")}
    if (config["stream"]["PHASE7_ENRICH"] != "0" or config["taskmanager"]["PHASE77_PROFILE"] != "1"
            or config["relay"]["PHASE77_PROFILE"] != "1"
            or len({c["PHASE7_MONGO_DB"] for c in config.values()}) != 1
            or len({c["PHASE7_HDFS_ROOT"] for c in config.values()}) != 1):
        raise RuntimeError("Need offline, consistently namespaced services and queue profiling")
    return containers, config["stream"]


def preflight(db, root):
    jobs = [j for j in http(FLINK + "/overview")[0]["jobs"]
            if j["state"] not in {"FINISHED", "FAILED", "CANCELED"}]
    if len(jobs) != 1 or jobs[0]["state"] != "RUNNING":
        raise RuntimeError("Expected one running Flink job")
    job = jobs[0]["jid"]
    vertices = http(f"{FLINK}/{job}")[0]["vertices"]
    if not any("Ordered Silver and Gold commit" in node["name"] for node in vertices):
        raise RuntimeError("Expected batched Phase 7.7 job")
    cp = http(f"{FLINK}/{job}/checkpoints")[0]
    last = cp["latest"]["completed"]
    if not last or not last["external_path"].startswith(
            f"hdfs://namenode:8020{root}/flink/checkpoints/{job}/chk-"):
        raise RuntimeError("Missing completed HDFS checkpoint")
    queue = ready_messages(STACK)
    head = mongo_head(db)
    if any(queue.values()) or http(API + "/health")[0]["revision"] != head:
        raise RuntimeError("Queue or projection not drained")
    return dict(job=job, checkpoint=last["id"], counts=cp["counts"], revision=head, queue=queue)


def record(report, action, **fields):
    report["timeline"].append(dict(at=now().isoformat(), action=action, **fields))


def publish(db, rows, report, name, timeout):
    result = publish_fixture(STACK, rows, uuid4().hex, timeout)
    if list(result["messages"].values()) != [r["article_key"] for r in rows]:
        raise RuntimeError("Publication identities or order changed")
    report["submissions"][name] = result
    manifests = result["manifests"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if db.relay_receipts.count_documents({"_id": {"$in": manifests}}) == len(manifests):
                record(report, name + "_confirmed", count=len(rows))
                return result["messages"]
        except AutoReconnect:
            pass
        time.sleep(.1)
    raise TimeoutError(f"Unconfirmed {name} publication")


def wait_drain(db, expected, report, timeout, phase, start=None):
    job = report["before"]["job"]
    cursor = report["before"]["revision"]
    pending, commits = set(expected), {}
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            cursor = find_expected_revisions(db, cursor, pending, expected, commits)
            report["unobserved_ids"] = sorted(pending)
            if start is not None:
                resumed = datetime.fromisoformat(report["start_requested_at"])
                after = [datetime.fromisoformat(v["committed_at"]) for v in commits.values()
                         if datetime.fromisoformat(v["committed_at"]) >= resumed]
                if after:
                    report.setdefault("first_gold_timestamp_after_start_s", (min(after) - resumed).total_seconds())
                    report.setdefault("rto_first_gold_observed_s", time.monotonic() - start)
                if not pending and phase == "recovery":
                    report.setdefault("rto_all_gold_observed_s", time.monotonic() - start)
            projected = http(API + "/health")[0]["revision"]
            info = http(f"{FLINK}/{job}/checkpoints")[0]
            checkpoint = info["latest"]["completed"]
            state = (cursor, projected, checkpoint["id"] if checkpoint else None)
            if state != last:
                record(report, phase, revision=cursor, projected=projected, checkpoint=state[2])
                last = state
            if not pending and cursor == projected and checkpoint:
                if phase == "recovery":
                    report.setdefault("rto_all_projected_s", time.monotonic() - start)
                latest = max(datetime.fromisoformat(v["committed_at"]) for v in commits.values())
                if checkpoint["trigger_timestamp"] > latest.timestamp() * 1000:
                    queue = ready_messages(STACK)
                    record(report, phase + "_queue", **queue)
                    if not any(queue.values()):
                        report[phase + "_checkpoint"] = dict(
                            id=checkpoint["id"], counts=info["counts"], restored=info["latest"].get("restored"))
                        if phase == "recovery":
                            report["rto_drained_s"] = time.monotonic() - start
                        return commits
        except (AutoReconnect, OSError) as exc:
            record(report, phase + "_unavailable", error=type(exc).__name__)
        time.sleep(.5)
    raise TimeoutError("Missing Gold commits, projection, checkpoint or queue drain")


def check_commits(expected, commits, initial, head):
    ordered = sorted(commits, key=lambda mid: commits[mid]["revision"])
    if (ordered != list(expected) or head != initial + len(expected)
            or [commits[mid]["revision"] for mid in ordered] != list(range(initial + 1, head + 1))
            or any(commits[mid]["article_key"] != expected[mid] for mid in ordered)):
        raise RuntimeError("Missing, duplicated, reordered or unexpected Gold operations")


def queue_trace(container, since):
    result = subprocess.run(["docker", "logs", "--since", since, container], check=True,
                            capture_output=True, text=True, encoding="utf8", errors="replace", timeout=30)
    records = []
    for line in (result.stdout + "\n" + result.stderr).splitlines():
        if "P77 {" in line:
            row = json.loads(line.partition("P77 ")[2])
            if row["stage"] in {"rabbit_queue_wait", "flink_checkpoint_ack"}:
                records.append(row)
    return sorted(records, key=lambda row: row["end_ms"])


def verify_orc(db, expected, submissions):
    """Verify raw hashes, re-derived message IDs and per-row Silver provenance."""
    paths = {p for item in submissions.values() for p in item["manifests"]}
    links = {}
    for mid, key in expected.items():
        row = db.catalog.find_one({"_id": key})
        path, ordinal = row["bronze_reference"].rsplit("#", 1)
        if path not in paths:
            raise RuntimeError("Unexpected Bronze origin")
        links[mid] = [key, path, int(ordinal), row["silver_manifest"], row["input_fingerprint"],
                      row["accident_label"], row["processing_version"]]
    script = """
import json,sys
from phase7.relay import envelope
from phase7.storage import Medallion
store=Medallion()
cache={}
def load(path):
    if path not in cache:
        manifest=json.loads(store.hdfs.read(path))
        cache[path]=(manifest,store.rows(manifest))
    return cache[path]
links=json.load(sys.stdin)
for mid,(key,path,ordinal,silver,fp,label,version) in links.items():
    manifest,rows=load(path)
    raw=envelope(rows[ordinal],path,manifest,ordinal)
    if raw["message_id"] != mid or raw["article_key"] != key:
        raise ValueError("Broken Bronze identity")
    row,=(r for r in load(silver)[1] if r["message_id"] == mid)
    if (row["article_key"],row["bronze_reference"],row["input_fingerprint"],
        row["accident_label"],row["processing_version"]) != (key,raw["bronze_reference"],fp,label,version):
        raise ValueError("Broken Silver identity")
print(json.dumps({p:m["sha256"] for p,(m,rows) in cache.items()}))
"""
    hashes = json.loads(command([*STACK, "exec", "-T", "stream", "python", "-c", script],
                                stdin=json.dumps(links), timeout=180))
    return {"lineages": len(links), "lineage_sha256": sha256(encoded(links)).hexdigest(),
            "shard_sha256": hashes}


def oracle(db, rows):
    """Replay the incident offline, independently of the optimized MongoDB path."""
    from unittest.mock import patch
    # The isolated benchmark image has no workstation review overrides.
    # Keep the exact processing_version comparison, including model inputs.
    with TemporaryDirectory() as empty:
        with patch("a2.processing.REVIEW", Path(empty) / "reviewed_classified.parquet"):
            return _oracle(db, rows)


def _oracle(db, rows):
    from a2.gold import apply_gold
    from a2.processing import review_annotations
    from batch.repository import CanonicalRepository
    from phase7.a2_kernel import TABLES, portable, public
    from phase7.stream import features, normalize

    keys = [r["article_key"] for r in rows]
    predicate = {"_id": {"$in": keys}}
    events = db.links.distinct("event_id", predicate)
    if not events:
        raise RuntimeError("No event membership after recovery")
    result = {}
    with TemporaryDirectory() as directory:
        folder = Path(directory)
        path = folder / "a2.duckdb"
        annotations = review_annotations()
        for i, row in enumerate(rows):
            msg = envelope(row, "bronze/fixture/oracle.manifest.json", {"sha256": "0"*64}, i)
            raw, fp, _ = normalize(msg, None)
            frame = features(raw, fp, annotations, folder, False)
            reference = portable(frame.row(0, named=True))
            actual = db.catalog.find_one({"_id": row["article_key"]})
            for field in ("article_key", "input_fingerprint", "accident_label", "duplicate_status",
                          "is_duplicate", "extraction_evidence", "processing_version"):
                if reference[field] != actual[field]:
                    raise ValueError(f"A2 {field} mismatch at index {i}")
            if actual["late_arrival"]:
                raise ValueError("Unexpected late flag in strictly increasing workload")
            if reference["accident_label"] == "accident":
                apply_gold(path, frame, 4, {})
        repo = CanonicalRepository(path)
        try:
            for name, (table, key) in TABLES.items():
                cursor = repo.connection.execute("SELECT * FROM " + table)
                columns = [col[0] for col in cursor.description]
                expected = {}
                for values in cursor.fetchall():
                    row = public(dict(zip(columns, values)))
                    if name != "reviews" or row["status"] == "pending":
                        expected[row[key]] = row
                query = {"_id": {"$in": events}} if name == "events" else predicate
                actual = {doc["_id"]: public(doc) for doc in db[name].find(query)}
                if actual.keys() != expected.keys():
                    raise ValueError(f"A2 {name} identities differ")
                for identity, row in expected.items():
                    for field, value in row.items():
                        if actual[identity].get(field) != value:
                            raise ValueError(f"A2 mismatch at {name}.{field}")
                result[name] = {"count": len(expected), "sha256": sha256(encoded(expected)).hexdigest()}
        finally:
            repo.close()
    result["membership"] = {key: sorted(db.links.distinct("_id", {"event_id": key})) for key in events}
    if any(set(members) - set(keys) for members in result["membership"].values()):
        raise ValueError("Cross-incident event")
    return result


def run(db, containers, config, rows, report, timeout):
    report["before"] = preflight(db, config["PHASE7_HDFS_ROOT"])
    head = report["before"]["revision"]
    keys = [r["article_key"] for r in rows]
    if len(set(keys)) != len(rows) or db.catalog.find_one({"_id": {"$in": keys}}):
        raise RuntimeError("Duplicate fixture keys or reused incident. Use fresh volumes for retries.")
    expected = publish(db, rows[:1], report, "seed", timeout)
    seed = wait_drain(db, expected, report, timeout, "seed")
    initial_link = db.links.find_one({"_id": keys[0]})
    if not initial_link:
        raise ValueError("Expected seed article to create a linked event before disruption")
    report["anchor"] = {"article_key": keys[0], "event_id": initial_link["event_id"],
                        "revision": next(iter(seed.values()))["revision"]}
    expected.update(publish(db, rows[1:-1], report, "backlog", timeout))
    probe = ("from phase7.relay import QUEUE, connect_broker; c,ch=connect_broker(); "
             "print(ch.queue_declare(queue=QUEUE,passive=True).method.message_count); c.close()")
    ready = int(command([*STACK, "exec", "-T", "relay", "python", "-c", probe]))
    pending, before = set(expected), {}
    find_expected_revisions(db, head, pending, expected, before)
    report.update(commits_before=before, confirmed_before=len(expected), ready_before=ready,
                  pending_before=sorted(pending))
    if len(pending) < 2:
        raise RuntimeError("Too few uncommitted records to demonstrate a fault")
    fault = report["fault"]
    started = interrupt(fault, containers[fault], report)
    # The sentinel proves that the restarted job can process a *new* accident
    # even if the service outage did not block all in-flight Gold operations.
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            current = http(f"{FLINK}/{report['before']['job']}")[0]["state"]
            if current in ("FAILED", "CANCELED", "FINISHED"):
                raise RuntimeError("Flink job failed during recovery")
            if current == "RUNNING" and mongo_head(db) >= head:
                break
        except (AutoReconnect, OSError):
            pass
        time.sleep(.5)
    else:
        raise TimeoutError("Waiting for Flink and MongoDB")
    recovered = wait_drain(db, expected, report, timeout, "recovery", started)
    report["rpo_missing_confirmed"] = sorted(set(expected) - recovered.keys())
    check_commits(expected, recovered, head, mongo_head(db))
    checkpoint = report["recovery_checkpoint"]
    if checkpoint["id"] <= report["seed_checkpoint"]["id"]:
        raise RuntimeError("No fresh checkpoint")
    if fault == "taskmanager" and (checkpoint["restored"] or {}).get("id", -1) < report["seed_checkpoint"]["id"]:
        raise RuntimeError("Flink did not restore from a checkpoint containing the seed")
    expected.update(publish(db, rows[-1:], report, "sentinel", timeout))
    commits = wait_drain(db, expected, report, timeout, "sentinel", started)
    report["commits_after"] = commits
    check_commits(expected, commits, head, mongo_head(db))
    if (any(commits[mid] != value for mid, value in before.items())
            or db.links.find_one({"_id": keys[0]})["event_id"] != initial_link["event_id"]):
        raise ValueError("Pre-fault commits or anchor changed")
    if "first_gold_timestamp_after_start_s" not in report:
        raise RuntimeError("No post-restart commit")
    report["trace"] = queue_trace(containers["taskmanager"], report["started_at"])
    deliveries = [row for row in report["trace"] if row["stage"] == "rabbit_queue_wait"]
    report["observed_deliveries"] = len(deliveries)
    report["observed_redeliveries"] = sum(row["redelivered"] for row in deliveries)
    report["observed_acks"] = sum(row.get("acked", 0) for row in report["trace"])
    if not deliveries or not report["observed_acks"]:
        raise RuntimeError("Missing source delivery or ACK telemetry")
    report["orc"] = verify_orc(db, expected, report["submissions"])
    report["oracle"] = oracle(db, rows)
    members = report["oracle"]["membership"].get(initial_link["event_id"], [])
    if not {keys[0], keys[-2], keys[-1]} <= set(members) or not report["oracle"]["reviews"]["count"]:
        raise ValueError("Expected linked reports across the failure and a pending review")
    state = extract(db)
    report["outbox"] = {"status": state["outbox_replay"], "revision": state["revision"],
                        "sha256": sha256(encoded(state)).hexdigest()}
    report["projection"] = consistency(db, API, set(keys))
    if (not report["projection"]["equal"]
            or set(report["projection"]["checked_memberships"]) != set(report["oracle"]["membership"])):
        raise RuntimeError("Projection mismatch or partial membership coverage")
    if isolated(PROJECT)[0] != containers:
        raise RuntimeError("Project changed during recovery")
    report["status"] = "passed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, choices=[PROJECT])
    parser.add_argument("--fault", choices=FAULTS)
    parser.add_argument("--attempt", type=int, choices=range(20), default=0)
    parser.add_argument("--fixture", type=Path, default=Path("data_artifacts/phase77/S.json"))
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--isolated", action="store_true")
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.execute and not (args.isolated and args.output and args.timeout >= 60):
        parser.error("Execution requires --isolated --output FILE and timeout >= 60")
    os.environ["HF_HUB_OFFLINE"] = "1"
    containers, config = isolated(args.project)
    with MongoClient(MONGO, tz_aware=True, serverSelectionTimeoutMS=2000) as client:
        db = client.get_database(config["PHASE7_MONGO_DB"], read_concern=ReadConcern("majority"))
        if not args.execute:
            print(json.dumps(preflight(db, config["PHASE7_HDFS_ROOT"])))
            return
        report = dict(project=PROJECT, config=config, status="running", incidents=[],
                      commit=command(["git", "rev-parse", "HEAD"]).strip(), source_sha256=S_SHA,
                      rto_basis="Stop request to observed outcome including hold, restart and polling. "
                                "Drain excludes the sentinel. First post-start commit can be the sentinel "
                                "if the backlog continued processing throughout the outage.",
                      rpo_basis="Confirmed message IDs missing after projection and queue drain.")
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf8") as out:
            for fault in ([args.fault] if args.fault else FAULTS):
                rows = fixture(args.fixture, fault, args.attempt)
                incident = dict(fault=fault, run_id=uuid4().hex, fixture_sha256=sha256(encoded(rows)).hexdigest(),
                                status="running", started_at=now().isoformat(), timeline=[], submissions={})
                report["incidents"].append(incident)
                print(f"Testing {fault}", flush=True)
                try:
                    run(db, containers, config, rows, incident, args.timeout)
                except BaseException as exc:
                    incident.update(status="failed", error=f"{type(exc).__name__}: {exc}")
                    report["status"] = "failed"
                    raise
                finally:
                    incident["finished_at"] = now().isoformat()
                    out.seek(0)
                    json.dump(report, out, indent=2)
                    out.truncate()
                    out.flush()
            report["status"] = "passed"
            out.seek(0)
            json.dump(report, out, indent=2)
            out.truncate()


if __name__ == "__main__":
    main()
