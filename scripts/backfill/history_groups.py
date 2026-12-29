"""Group expensive Analytics scans in the dedicated historical worker only."""

import shutil
from tempfile import gettempdir
from datetime import date
from time import monotonic


class HistoryRequests:
    """Give full-catalog reconciliation extra time in the pinned runner only."""

    def __init__(self, client):
        self.client = client

    def __getattr__(self, name):
        return getattr(self.client, name)

    def get(self, url, **kwargs):
        if url.endswith("/analytics/pipeline"):
            kwargs["timeout"] = (15, 600)
        return self.client.get(url, **kwargs)


def compact_snapshot(store, inputs, keys):
    """Read context and check for retractions in the same fenced Mongo snapshot."""

    def read(session):
        db = store.db
        revision = db.head.find_one({"_id": "gold"}, session=session)["revision"]
        query = {"_id": {"$in": list(keys)}}
        if db.articles.find_one(query, {"_id": 1}, session=session):
            return None
        context = {"_id": {"$in": list(inputs)}}
        rows = {
            name: list(db[name].find(context, session=session)) for name in ("catalog", "extracted")
        }
        rows.update(articles=[], events=[], links=[], reviews=[])
        return revision, rows

    return store._transaction(read)


def install_sparse(batch, store_type):
    # Single writer. Each proposal uses only the immediately preceding Silver frame.
    process = batch.process_window
    snapshot = store_type.snapshot
    sparse = None

    def window(*args, **kwargs):
        nonlocal sparse
        sparse = None
        frame = process(*args, **kwargs)
        if not frame.is_empty() and not (frame["accident_label"] == "accident").any():
            sparse = frame["article_key"].to_list()
        return frame

    def scoped(store, *, article_key=None, input_keys=None):
        if sparse and article_key is None and input_keys and set(sparse).issubset(input_keys):
            result = compact_snapshot(store, input_keys, sparse)
            if result is not None:
                print("history empty matching input", len(sparse), flush=True)
                return result
        return snapshot(store, article_key=article_key, input_keys=input_keys)

    batch.process_window = window
    store_type.snapshot = scoped


def grouped_execute(runner, folder, state, db, storage, inventory, save):
    """Retain daily transactions. Only advance verified after a full API reconciliation."""
    store = runner.GoldStore(db)
    store.initialize()
    counts = inventory["daily"]
    done = state["completed"]
    verified = set(state["verified"])
    tasks = [
        (stage, day, revisit)
        for stage, day, revisit in runner.plan(
            date.fromisoformat(k) for k, v in counts.items() if v
        )
        if stage + "/" + day.isoformat() not in verified
    ]
    pending = {}
    replay_head = db.head.find_one({"_id": "gold"})["revision"]
    started = monotonic()
    for idx, (stage, day, revisit) in enumerate(tasks):
        key = day.isoformat()
        if min(shutil.disk_usage(folder).free, shutil.disk_usage(gettempdir()).free) < 2 * 1024**3:
            raise RuntimeError("Less than 2 GiB available")
        save(stage=stage, day=key, revisit=revisit, state="importing")
        keys, sha, name = runner.publish(
            storage, folder / "input" / f"{key}.parquet", key, counts[key]
        )
        save(state="batch")
        (receipt,) = runner.backfill(store, storage, day, day + runner.DAY, enrich=False)
        revision = receipt["revision"]
        details = runner.confirm(db, storage, key, revision, keys)
        pending[key] = dict(
            rows=counts[key],
            unique=len(keys),
            revision=revision,
            sha256=sha,
            bronze=name,
            **details,
        )
        save(state="confirmed", pending_days=list(pending), pending_revision=revision)
        boundary = idx + 1 == len(tasks) or tasks[idx + 1][0] != stage
        group_head = max(state["revision"], max(r["revision"] for r in pending.values()))
        if group_head < replay_head and not boundary:
            continue
        if (
            not boundary
            and len(pending) < 64
            and sum(x["unique"] for x in pending.values()) < 24000
            and monotonic() - started < 300
        ):
            continue
        merged = {**done, **pending}
        expected = sum(v["unique"] for v in merged.values())
        save(state="checking_api")
        head, metrics = runner.check_api(db, expected)
        if head != group_head:
            raise RuntimeError("Concurrent writer or unexpected revision at group boundary")
        done.update(pending)
        state["verified"].extend(stage + "/" + k for k in pending)
        print(
            "history verified group",
            len(pending),
            "days",
            round(monotonic() - started, 2),
            "seconds",
            flush=True,
        )
        save(
            state="committed",
            revision=head,
            metrics=metrics,
            pending_days=[],
            pending_revision=None,
        )
        pending.clear()
        started = monotonic()
    if sum(v["unique"] for v in done.values()) != inventory["unique_articles"]:
        raise ValueError("Inventory not covered")
    save(state="complete")
