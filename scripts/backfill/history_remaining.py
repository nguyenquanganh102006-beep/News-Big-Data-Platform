"""Process unconfirmed historical days in the isolated MongoDB/HDFS namespace."""

import argparse
import hashlib
import json
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from news_platform.batch.schedule import backfill
from news_platform.database.gold import GoldStore
from news_platform.storage.medallion import Medallion
from news_platform.streaming.relay import mongo
from scripts.backfill.history_runner import confirm, publish


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--all", action="store_true", help="Process baseline and frozen supplements"
    )
    args = parser.parse_args()
    original = Path("/history-input")
    output = Path("/history-output")
    inventory = json.loads((original / "inventory.json").read_bytes())
    previous = json.loads((original / "status.json").read_bytes())
    counts = inventory["daily"].copy()
    supplements = {}
    if args.all:
        for manifest in sorted((original / "supplement").glob("[0-9]*/delta.json")):
            delta = json.loads(manifest.read_bytes())
            for day, count in delta["daily"].items():
                path = manifest.parent / "input" / f"{day}.parquet"
                supplements.setdefault(day, []).append((path, delta["checksums"][day]))
                counts[day] = counts.get(day, 0) + count
    remaining = {
        date.fromisoformat(day)
        for day, n in counts.items()
        if n and (args.all or day not in previous["completed"])
    }
    if not remaining:
        raise ValueError("No unconfirmed history days")
    context = {
        day - timedelta(days=offset)
        for day in remaining
        for offset in (1, 2, 3)
        if counts.get((day - timedelta(days=offset)).isoformat())
    } - remaining
    days = sorted(context | remaining)
    for day in days:
        if (
            day.isoformat() in inventory["daily"]
            and not (original / "input" / f"{day}.parquet").is_file()
        ):
            raise FileNotFoundError(f"Missing frozen input for {day}")

    storage = Medallion()
    client, db = mongo()
    expected_db, expected_root = (
        ("phase7_history_full", "/a2_history_full")
        if args.all
        else ("phase7_live_mongo", "/a2_live_mongo")
    )
    if db.name != expected_db or storage.hdfs.root != expected_root:
        client.close()
        raise ValueError("Expected isolated history destinations")
    progress = output / ("full.json" if args.all else "remaining.json")
    plan = hashlib.sha256(
        json.dumps(
            [
                counts,
                {
                    day: [checksum for _, checksum in entries]
                    for day, entries in supplements.items()
                },
            ],
            sort_keys=True,
        ).encode()
    ).hexdigest()
    state = dict(
        remaining=sorted(map(str, remaining)),
        context=sorted(map(str, context)),
        completed={},
        plan_sha256=plan,
        total_rows=sum(counts[day.isoformat()] for day in days),
    )
    if progress.exists():
        prior = json.loads(progress.read_bytes())
        if any(prior.get(key) != state[key] for key in ("remaining", "context", "plan_sha256")):
            raise ValueError("Prior run has a different input plan")
        state = prior

    def save(**changes):
        state.update(changes)
        temporary = progress.with_suffix(".tmp")
        temporary.write_text(json.dumps(state, indent=2), encoding="utf8")
        temporary.replace(progress)
        print(json.dumps(changes), flush=True)

    with client, TemporaryDirectory() as temporary:
        store = GoldStore(db)
        store.initialize()
        for day in days:
            key = day.isoformat()
            if key in state["completed"]:
                continue
            save(status="processing", day=key, rows=counts[key])
            source = original / "input" / f"{key}.parquet"
            if key in supplements:
                tables = [pl.read_parquet(source)] if source.exists() else []
                for path, expected in supplements[key]:
                    if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
                        raise ValueError(f"Supplement checksum mismatch: {path}")
                    tables.append(pl.read_parquet(path))
                table = pl.concat(tables, how="diagonal_relaxed")
                if table["article_key"].n_unique() != counts[key]:
                    raise ValueError(f"Duplicate or missing supplement rows: {key}")
                source = Path(temporary) / "daily.parquet"
                table.sort("pub_date", "article_key").write_parquet(source)
            keys, checksum, bronze = publish(storage, source, key, counts[key])
            (receipt,) = backfill(store, storage, day, day + timedelta(days=1), enrich=False)
            details = confirm(db, storage, key, receipt["revision"], keys)
            state["completed"][key] = dict(
                rows=len(keys),
                revision=receipt["revision"],
                sha256=checksum,
                bronze=bronze,
                **details,
            )
            save(status="committed", day=key, revision=receipt["revision"])
        save(status="complete")


if __name__ == "__main__":
    main()
