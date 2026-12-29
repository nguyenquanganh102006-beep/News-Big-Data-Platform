"""Daily UTC batch scheduler and explicit [start, end) UTC historical backfill.

Run python -m news_platform.batch.schedule for the daemon or add --once for one due tick.
Use --backfill 2026-01-01 2026-02-01 to reconcile January independently.
"""

import argparse
from datetime import date, datetime, time, timedelta, timezone
import json
import logging
from time import sleep

from news_platform.common.config import BATCH_SECONDS
from news_platform.common.processing import version
from news_platform.batch.pipeline import BATCH_CONTRACT, BatchWindow, run_window
from news_platform.database.gold import GoldStore
from news_platform.streaming.relay import mongo
from news_platform.storage.medallion import Medallion, digest, json_bytes


DAY = timedelta(seconds=BATCH_SECONDS)
UTC = timezone.utc


def midnight(day):
    return datetime.combine(day, time.min, tzinfo=UTC)


class FrozenBronze:
    """Keep the dirty check and batch operation ID on the same input snapshot."""

    def __init__(self, store, storage, window, *, revisit=False):
        self.watermark = store.db.head.find_one({"_id": "gold"})["revision"]
        self.hdfs = getattr(storage, "hdfs", None)
        self.rows = storage.rows
        self.publish = storage.publish
        self.by_day = {}
        self.revisit = revisit
        self.dependencies = []
        if revisit:
            # The L1 context spans one day, while a match can depend on the
            # preceding three days. Fingerprint the extra days without adding
            # their articles to the writable Silver window.
            day = window.start - timedelta(hours=72)
            while day < window.context:
                self.dependencies.extend(
                    sorted(
                        (path, m["sha256"])
                        for path, m in storage.manifests("bronze", day.date().isoformat())
                    )
                )
                day += DAY
        day = window.context
        while day < window.end:
            key = day.date().isoformat()
            entries = sorted(storage.manifests("bronze", key), key=lambda pair: pair[0])
            if entries:
                self.by_day[key] = entries
            day += DAY

    def manifests(self, layer, partition):
        if layer != "bronze":
            raise ValueError("Only Bronze manifests are frozen")
        return self.by_day.get(partition, ())

    def fingerprints(self, enrich):
        processing = version()
        return {
            day: digest(
                json_bytes(
                    [
                        BATCH_CONTRACT,
                        processing,
                        enrich,
                        [(path, m["sha256"]) for path, m in entries],
                    ]
                )
            )
            for day, entries in self.by_day.items()
        }


def backfill(store, storage, start, end, *, enrich=True):
    """Retry via the per-window Gold operation receipt, independent of the daily clock."""
    if start >= end:
        raise ValueError("Backfill requires start < end")
    day = midnight(start)
    while day < midnight(end):
        window = BatchWindow(day, day + DAY, day - DAY)
        frozen = FrozenBronze(store, storage, window, revisit=True)
        key = day.date().isoformat()
        if key in frozen.by_day:
            revision = run_window(store, frozen, window, enrich=enrich)
            if revision is None:
                raise RuntimeError(f"Dated Bronze input produced no backfill receipt for {key}")
            yield {"day": key, "revision": revision}
        day += DAY


def tick(store, storage, now, *, enrich=True):
    """Advance by exactly one due UTC boundary, even after a long outage."""
    if now.utcoffset() is None:
        raise ValueError("A timezone-aware clock is required")
    today = midnight(now.astimezone(UTC).date())
    checkpoints = store.db.batch_schedule
    key = {"_id": "daily"}
    checkpoints.update_one(key, {"$setOnInsert": {"next": today.isoformat()}}, upsert=True)
    checkpoint = checkpoints.find_one(key)
    cutoff = datetime.fromisoformat(checkpoint["next"])
    if cutoff > now:
        return {"status": "waiting", "next": cutoff.isoformat()}
    window = BatchWindow.incremental(cutoff)
    # A stream article can arrive after the normal 72-hour window has closed.
    # Persist its day and dependent days until all receipts exist, even if a
    # crash occurs after the first backfill clears the unchecked label.
    late = set(checkpoint.get("pending_days", []))
    for group in store.db.catalog.aggregate(
        [
            {
                "$match": {
                    "duplicate_status": "unchecked",
                    "published_at": {"$lt": window.start.isoformat()},
                }
            },
            {"$group": {"_id": {"$substrBytes": ["$published_at", 0, 10]}}},
        ]
    ):
        first = date.fromisoformat(group["_id"])
        for offset in range(4):
            day = first + offset * DAY
            if day < window.start.date():
                late.add(day.isoformat())
    if late:
        result = checkpoints.update_one(
            {**key, "next": checkpoint["next"]}, {"$set": {"pending_days": sorted(late)}}
        )
        if result.matched_count != 1:
            raise RuntimeError("Another scheduler advanced this cutoff")
    recovered = []
    for iso_day in sorted(late):
        day = date.fromisoformat(iso_day)
        recovered.extend(backfill(store, storage, day, day + DAY, enrich=enrich))
    frozen = FrozenBronze(store, storage, window, revisit=bool(recovered))
    hashes = frozen.fingerprints(enrich)
    previous = checkpoint.get("hashes", {})
    # Yesterday's context can affect a copy in the first eligible UTC day.
    dirty = bool(recovered) or any(previous.get(k) != v for k, v in hashes.items())
    has_rows = any(day >= window.start.date().isoformat() for day in hashes)
    revision = None
    if dirty and has_rows:
        revision = run_window(store, frozen, window, enrich=enrich)
        if revision is None:
            raise RuntimeError("Dated Bronze input produced no batch receipt")
    result = {
        "status": "committed" if revision is not None or recovered else "unchanged",
        "backfilled": recovered,
        "cutoff": cutoff.isoformat(),
        "revision": revision,
        "next": (cutoff + DAY).isoformat(),
    }
    # On crash after Gold commit the worker recovers the same operation receipt.
    updated = checkpoints.update_one(
        {**key, "next": checkpoint["next"]},
        {"$set": {**result, "hashes": hashes, "pending_days": []}},
    )
    if updated.matched_count != 1:
        raise RuntimeError("Another scheduler advanced this cutoff")
    return result


def maintain(storage, result):
    """A storage failure must never roll back an accepted Gold revision."""
    from news_platform.storage.compact import maintain_day

    days = {row["day"] for row in result.get("backfilled", ())}
    if "day" in result:
        days.add(result["day"])
    if result.get("status") == "committed" and result.get("revision") is not None:
        cutoff = datetime.fromisoformat(result["cutoff"]).date()
        days.update((cutoff - i * DAY).isoformat() for i in (1, 2, 3))
    for day in sorted(days):
        try:
            reports = maintain_day(storage, day)
            logging.info(
                "Compacted %d shards for %s", sum(x["newly_covered"] for x in reports), day
            )
        except Exception:
            logging.exception("Silver compaction failed for %s, originals retained", day)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--once", action="store_true")
    modes.add_argument("--backfill", nargs=2, type=date.fromisoformat, metavar=("START", "END"))
    parser.add_argument("--no-enrich", action="store_true")
    args = parser.parse_args()
    client, database = mongo()
    try:
        store = GoldStore(database)
        store.initialize()
        storage = Medallion()
        if args.backfill:
            for result in backfill(store, storage, *args.backfill, enrich=not args.no_enrich):
                maintain(storage, result)
                print(json.dumps(result), flush=True)
            return
        while True:
            try:
                result = tick(store, storage, datetime.now(UTC), enrich=not args.no_enrich)
                maintain(storage, result)
                print(json.dumps(result), flush=True)
                if args.once:
                    return
                due = datetime.fromisoformat(result["next"])
                sleep(max(0, (due - datetime.now(UTC)).total_seconds()))
            except Exception:
                if args.once:
                    raise
                logging.exception("Daily reconciliation failed, retrying pending cutoff in 60s")
                sleep(60)
    finally:
        client.close()


if __name__ == "__main__":
    main()
