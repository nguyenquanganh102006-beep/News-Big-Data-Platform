"""Import dated real articles and drive the production scheduler's Batch V4 backfill.

Run as the sole writer against the live history namespace with the validated
inventory mounted at /history. No publisher, stream or scheduler daemon is started.
"""

import argparse
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
import shutil
import sys
import time

import polars as pl
from pymongo.errors import AutoReconnect
import requests

from news_platform.common.processing import version
from news_platform.batch.pipeline import BATCH_CONTRACT
from news_platform.database.gold import GoldStore, read_outbox
from news_platform.streaming.relay import mongo, normalized_bronze
from news_platform.batch.schedule import DAY, backfill
from news_platform.storage.medallion import Medallion, digest
from .history_groups import HistoryRequests, grouped_execute, install_sparse

MONGO_SNAPSHOT_WORKER = True


def plan(days):
    """Pilot newest, then chronological bands and their affected successors."""
    ordered = sorted(set(days), reverse=True)
    seen = set()
    for stage, limit in (
        ("pilot", 1),
        ("7", 7),
        ("30", 30),
        ("90", 90),
        ("180", 180),
        ("all", len(ordered)),
    ):
        incoming = set(ordered[:limit]) - seen
        if not incoming:
            continue
        affected = {d + n * DAY for d in incoming for n in (1, 2, 3)} & seen
        for day in sorted(incoming | affected):
            yield stage, day, day in affected
        seen.update(incoming)


def now():
    return datetime.now(timezone.utc).isoformat()


def publish(storage, path, day, expected):
    """One immutable historical observation per UTC day, even across retries."""
    payload = path.read_bytes()
    checksum = digest(payload)
    observation = f"history-v4/{day}/{checksum}"
    entries = list(storage.manifests("bronze", day))
    if entries:
        if len(entries) != 1 or entries[0][1]["observation"] != observation:
            raise ValueError(f"Unrelated or modified historical manifest for {day}")
        name, manifest = entries[0]
        rows = storage.rows(manifest)
    else:
        rows = json.loads(pl.read_parquet(payload).write_json())
    keys = set()
    for row in rows:
        key = normalized_bronze(row)["article_key"]
        if key != row["article_key"] or key in keys:
            raise ValueError(f"Invalid or duplicated article_key on {day}")
        stamp = datetime.fromisoformat(row["pub_date"])
        if stamp.tzinfo is None or stamp.astimezone(timezone.utc).date().isoformat() != day:
            raise ValueError(f"Publication outside {day}")
        keys.add(key)
    if not keys or len(keys) != expected:
        raise ValueError(f"Inventory count mismatch on {day}")
    if not entries:
        name = storage.publish("bronze", day, observation, rows)
    return keys, checksum, name


def confirm(db, storage, day, revision, keys):
    """Check persisted Silver, revision outbox, per-article state and affected memberships."""
    header = db.revisions.find_one({"_id": revision})
    if not header or header["source"] != "batch":
        raise ValueError("Missing Batch receipt")
    operation = header["operation_id"]
    change = read_outbox(db, header)
    if {r["_id"] for r in change["upserts"]["catalog"]} != keys:
        raise ValueError("Batch input and committed catalog differ")
    del change
    manifests = [
        (p, m) for p, m in storage.manifests("silver/batch", day) if m["observation"] == operation
    ]
    if len(manifests) != 1:
        raise ValueError("Missing or repeated committed Silver shard")
    name, manifest = manifests[0]
    if manifest["rows"] != len(keys) or {r["article_key"] for r in storage.rows(manifest)} != keys:
        raise ValueError("Silver keys do not match Bronze")
    query = {"_id": {"$in": list(keys)}}
    fields = {"article_key": 1, "revision": 1, "accident_label": 1, "is_duplicate": 1}
    records = list(db.catalog.find(query, fields))
    if len(records) != len(keys) or any(
        r["article_key"] != r["_id"] or r["revision"] != revision for r in records
    ):
        raise ValueError("Catalog key or revision mismatch")
    accidents = {r["_id"] for r in records if r["accident_label"] == "accident"}
    duplicates = {r["_id"] for r in records if r["is_duplicate"]}
    if (
        duplicates - accidents
        or {r["_id"] for r in db.extracted.find(query, {"_id": 1})} != accidents
    ):
        raise ValueError("Invalid duplicate or extraction state")
    eligible = accidents - duplicates
    if {r["_id"] for r in db.articles.find(query, {"_id": 1})} != eligible:
        raise ValueError("Unexpected Gold matching input")
    links = list(db.links.find(query, {"event_id": 1, "article_key": 1}))
    if any(r["_id"] != r["article_key"] or r["_id"] not in eligible for r in links):
        raise ValueError("Invalid article membership")
    ids = {r["event_id"] for r in links}
    if db.events.count_documents({"_id": {"$in": list(ids)}}) != len(ids):
        raise ValueError("Missing event for a linked article")
    return dict(
        silver=name,
        accidents=len(accidents),
        duplicates=len(duplicates),
        matching=len(eligible),
        linked=len(links),
    )


def check_api(db, expected):
    api = os.getenv("PHASE7_ANALYTICS_URL", "http://analytics:8084").rstrip("/")
    revision = db.head.find_one({"_id": "gold"})["revision"]
    response = requests.get(api + "/health", timeout=15)
    response.raise_for_status()
    health = response.json()
    if health.get("backend") != "mongodb" or health["revision"] != revision:
        raise ValueError("Wrong Analytics backend or revision")
    response = HistoryRequests(requests).get(api + "/analytics/pipeline")
    response.raise_for_status()
    view = response.json()
    metrics = view["result"]
    if (
        view["revision"] != revision
        or metrics["silver"] != expected
        or metrics["events"] != db.events.count_documents({})
    ):
        raise ValueError("Analytics totals or revision disagree with Gold")
    return revision, metrics


def execute(folder, state, db, storage, inventory, save):
    store = GoldStore(db)
    store.initialize()
    counts = inventory["daily"]
    done = state["completed"]
    for stage, day, revisit in plan(date.fromisoformat(k) for k, count in counts.items() if count):
        key = day.isoformat()
        task = stage + "/" + key
        if task in state["verified"]:
            continue
        # The pilot must pass replay and dashboard validation before grouping.
        if (
            stage != "pilot"
            and state.get("replay_verified")
            and (folder / "inventory.json").is_file()
        ):
            return grouped_execute(
                sys.modules[__name__], folder, state, db, storage, inventory, save
            )
        if (
            shutil.disk_usage(folder).free < 2 * 1024**3
            or shutil.disk_usage("/tmp").free < 2 * 1024**3
        ):
            raise RuntimeError("Less than 2 GiB disk space remaining")
        save(stage=stage, day=key, revisit=revisit, state="importing")
        source = folder / "input" / f"{key}.parquet"
        if not source.exists():
            save(state="waiting_input")
            while not source.exists():
                if (folder / "inventory.json").exists():
                    raise FileNotFoundError(source)
                time.sleep(5)
            save(state="importing")
        keys, sha, name = publish(storage, source, key, counts[key])
        save(state="batch")
        (receipt,) = backfill(store, storage, day, day + DAY, enrich=False)
        revision = receipt["revision"]
        details = confirm(db, storage, key, revision, keys)
        if stage == "pilot":
            save(state="replay")
            before = db.head.find_one({"_id": "gold"})["revision"]
            (replay,) = backfill(store, storage, day, day + DAY, enrich=False)
            if receipt != replay or db.head.find_one({"_id": "gold"})["revision"] != before:
                raise ValueError("Backfill replay changed Gold")
        expected = sum(v["unique"] for k, v in done.items() if k != key) + len(keys)
        head, metrics = check_api(db, expected)
        done[key] = dict(
            rows=counts[key],
            unique=len(keys),
            revision=revision,
            sha256=sha,
            bronze=name,
            **details,
        )
        if stage == "pilot":
            save(state="await_dashboard", revision=head, metrics=metrics, replay_verified=True)
            gate = folder / "dashboard.ok"
            while not gate.exists() or gate.read_text("utf-8-sig").strip() != str(head):
                time.sleep(3)
        state["verified"].append(task)
        save(state="committed", revision=head, metrics=metrics)
    if sum(d["unique"] for d in done.values()) != inventory["unique_articles"]:
        raise ValueError("Inventory not covered")
    save(state="complete")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--root", required=True)
    parser.add_argument("--folder", type=Path, default=Path("/history"))
    args = parser.parse_args(argv)
    folder = args.folder
    # Allow the newest completed partition to start while older files are exported.
    source = folder / "inventory.json"
    if not source.exists():
        source = folder / "inventory.ready.json"
    inventory_data = source.read_bytes()
    inventory = json.loads(inventory_data)
    if BATCH_CONTRACT != "phase7-batch-v4" or not inventory["unique_articles"]:
        raise RuntimeError("Expected V4 and nonempty real inventory")
    identity = dict(
        database=args.database,
        root=args.root,
        contract=BATCH_CONTRACT,
        processing=version(),
        inventory_sha256=digest(json.dumps(inventory, sort_keys=True).encode()),
        enrich=False,
    )
    path = folder / "status.json"
    state = (
        json.loads(path.read_bytes())
        if path.exists()
        else dict(
            **identity,
            started_at=now(),
            completed={},
            verified=[],
            retries=0,
            errors=[],
            revision=0,
        )
    )
    if any(state[k] != v for k, v in identity.items()):
        raise RuntimeError("Changed history input, processing version or destination")

    def save(**changes):
        state.update(changes, updated_at=now())
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf8")
        temp.replace(path)
        print(
            now(),
            state.get("stage"),
            state.get("day"),
            state["state"],
            "days",
            len(state["completed"]),
            "revision",
            state["revision"],
            flush=True,
        )

    client, db = mongo()
    try:
        storage = Medallion()
        if (
            db.name != args.database
            or storage.hdfs.root != args.root
            or storage.hdfs.replication != 2
            or not args.root.startswith("/")
            or args.root == "/"
        ):
            raise RuntimeError("Wrong MongoDB database, HDFS namespace or replication factor")
        if not path.exists() and (
            db.catalog.find_one()
            or db.revisions.find_one()
            or next(storage.manifests("bronze"), None)
        ):
            raise RuntimeError("Refusing to mix a new historical run with unrelated existing data")
        if state.get("state") == "error":
            save(state="retrying", retries=state["retries"] + 1)
        from news_platform.batch import pipeline

        install_sparse(pipeline, GoldStore)
        for attempt in range(3):
            try:
                execute(folder, state, db, storage, inventory, save)
                return
            except (AutoReconnect, requests.Timeout, requests.ConnectionError) as exc:
                if attempt >= 2:
                    raise
                state["errors"].append(f"{now()} {type(exc).__name__}")
                save(state="retrying", retries=state["retries"] + 1)
                time.sleep(15)
    except Exception as exc:
        state["errors"].append(f"{now()} {type(exc).__name__}: {str(exc)[:180]}")
        save(state="error")
        raise
    finally:
        client.close()


if __name__ == "__main__":
    main()
