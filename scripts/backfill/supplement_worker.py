"""Append one frozen crawl wave using the pinned historical worker's own Batch v4."""

from datetime import date, datetime, timedelta, timezone
from functools import partial
from hashlib import sha256
import json
from pathlib import Path
import sys


def plan(changed, days):
    affected = {date.fromisoformat(key) + timedelta(days=n) for key in changed for n in range(4)}
    for day in sorted(affected.intersection(days)):
        yield "supplement", day, day.isoformat() not in changed


def publish(runner, delta, storage, path, day, expected):
    entries = list(storage.manifests("bronze", day))
    keys = set()
    added = delta["daily"].get(day, 0)
    checksum = delta["checksums"].get(day)
    observation = f"history-v4/supplement-2026/{day}/{checksum}"
    name = None
    for entry, manifest in entries:
        if not manifest["observation"].startswith("history-v4/"):
            raise ValueError(f"Unexpected live input on {day}")
        if manifest["observation"] == observation:
            name = entry
            continue
        for row in storage.rows(manifest):
            key = row["article_key"]
            if key in keys:
                raise ValueError(f"Repeated historical key on {day}")
            keys.add(key)
    if len(keys) != expected - added:
        raise ValueError(f"Unexpected historical count on {day}")
    if not added:
        return keys, None, entries[0][0]
    payload = path.read_bytes()
    if sha256(payload).hexdigest() != checksum:
        raise ValueError(f"Changed queue input on {day}")
    rows = json.loads(runner.pl.read_parquet(payload).write_json())
    for row in rows:
        key = runner.normalized_bronze(row)["article_key"]
        stamp = datetime.fromisoformat(row["pub_date"])
        if (
            key in keys
            or key != row["article_key"]
            or not stamp.tzinfo
            or stamp.astimezone(timezone.utc).date().isoformat() != day
        ):
            raise ValueError(f"Invalid supplement row on {day}")
        keys.add(key)
    if len(keys) != expected:
        raise ValueError(f"Supplement count mismatch on {day}")
    if name is None:
        name = storage.publish("bronze", day, observation, rows)
    return keys, checksum, name


def prepare(folder, previous, delta, runner):
    if previous["state"] != "complete" or previous.get("pending_days"):
        raise RuntimeError("Earlier batch has not finished")
    base = {day: item["unique"] for day, item in previous["completed"].items()}
    if (
        sum(base.values()) != previous["metrics"]["silver"]
        or sum(delta["daily"].values()) != delta["unique_articles"]
    ):
        raise ValueError("Inconsistent initial totals")
    for day, count in delta["daily"].items():
        # A January 1 local publication may belong to the previous UTC day.
        if (
            not date(2025, 12, 31) <= date.fromisoformat(day) <= date(2027, 1, 1)
            or count <= 0
            or not delta["checksums"][day]
        ):
            raise ValueError(day)
        base[day] = base.get(day, 0) + count
    inventory = dict(
        daily=base,
        unique_articles=sum(base.values()),
        delta=delta,
        parent_revision=previous["revision"],
    )
    fingerprint = sha256(json.dumps(inventory, sort_keys=True).encode()).hexdigest()
    path = folder / "status.json"
    if path.exists():
        if json.loads(path.read_bytes())["inventory_sha256"] != fingerprint:
            raise ValueError("Changed wave or previous checkpoint")
        return
    state = {
        key: previous[key]
        for key in (
            "database",
            "root",
            "contract",
            "processing",
            "enrich",
            "revision",
            "metrics",
            "completed",
        )
    }
    state.update(
        inventory_sha256=fingerprint,
        started_at=runner.now(),
        state="queued",
        errors=[],
        retries=0,
        verified=[],
        replay_verified=True,
    )
    for target, data in ((folder / "inventory.json", inventory), (path, state)):
        temp = target.with_suffix(".tmp")
        temp.write_text(json.dumps(data), encoding="utf8")
        temp.replace(target)


def main():
    from . import history_runner as runner
    from .history_layout import DB, PREFIX

    root = Path("/history")
    index = int(sys.argv[1])
    folder = root / "supplement" / f"{index:06d}"
    parent = root if index == 1 else folder.parent / f"{index - 1:06d}"
    delta = json.loads((folder / "delta.json").read_bytes())
    previous = json.loads((parent / "status.json").read_bytes())
    if (
        previous["processing"] != runner.version()
        or previous["database"] != DB
        or previous["root"] != PREFIX
        or previous["contract"] != runner.BATCH_CONTRACT
        or previous["enrich"]
    ):
        raise RuntimeError("Previous checkpoint belongs to a different build or destination")
    prepare(folder, previous, delta, runner)
    runner.plan = partial(plan, delta["daily"])
    runner.publish = partial(publish, runner, delta)
    runner.main(
        [
            "--folder",
            str(folder),
            "--database",
            DB,
            "--root",
            PREFIX,
        ]
    )


if __name__ == "__main__":
    main()
