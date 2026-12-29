"""Isolated simulation of nine independent incidents per extracted article at revision 124."""

from datetime import datetime, timezone, timedelta
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import time

from news_platform.database.gold import GoldStore
from scripts.backfill.history_runner import confirm, publish
from news_platform.streaming.relay import mongo, normalized_bronze
from news_platform.batch.schedule import backfill
from news_platform.storage.medallion import Medallion

DB = "phase7_sim124"
ROOT = "/a2_sim124"
N = 10449
DAY = timedelta(days=1)


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf8")
    tmp.replace(path)


def prepare(folder):
    import polars as pl
    from scripts.simulation.sim_variants import variants

    path = folder / "parents.jsonl"
    if (
        sha256(path.read_bytes()).hexdigest()
        != "0249338f5bf50b0b526db13e0a0158d175107873e82c57a21f2df4de16bdbd40"
    ):
        raise ValueError("Expected the frozen revision 124 extract")
    # The scratch index bounds RAM and enforces global identity uniqueness.
    with sqlite3.connect(folder / "stage.sqlite") as conn:
        conn.execute("CREATE TEMP TABLE input(day TEXT, k TEXT PRIMARY KEY, payload TEXT)")
        with path.open(encoding="utf8") as stream:
            for line in stream:
                parent = json.loads(line)
                children = list(variants(parent))
                if len(children) != 9 or len({r["pub_date"][:10] for r in children}) != 9:
                    raise ValueError("Need nine dated variants")
                for row in [parent, *children]:
                    if normalized_bronze(row)["article_key"] != row["article_key"]:
                        raise ValueError("Unexpected identity")
                    day = datetime.fromisoformat(row["pub_date"]).astimezone(timezone.utc).date()
                    conn.execute(
                        "INSERT INTO input VALUES (?,?,?)",
                        (day.isoformat(), row["article_key"], json.dumps(row, ensure_ascii=False)),
                    )
        conn.execute("CREATE INDEX by_day ON input(day,k)")
        daily = dict(conn.execute("SELECT day,count(*) FROM input GROUP BY day ORDER BY day"))
        if sum(daily.values()) != N * 10:
            raise ValueError("Unexpected input count")
        for day in daily:
            rows = [
                json.loads(x)
                for (x,) in conn.execute("SELECT payload FROM input WHERE day=? ORDER BY k", (day,))
            ]
            pl.DataFrame(rows, infer_schema_length=None).write_parquet(folder / (day + ".parquet"))
        save(folder / "daily.json", daily)


class ForwardStore(GoldStore):
    """Only for a new, single-writer, chronological replay without updates."""

    def snapshot(self, *, input_keys):
        def read(session):
            revision = self.db.head.find_one({"_id": "gold"}, session=session)["revision"]

            def find(name, query):
                return list(self.db[name].find(query, session=session))

            # A2 past-only candidates cannot predate this 72h anchor bound.
            events = find(
                "events", {"anchor_published_at": {"$gte": (self.day - 3 * DAY).isoformat()}}
            )
            links = find("links", {"event_id": {"$in": [r["_id"] for r in events]}})
            articles = find("articles", {"_id": {"$in": [r["_id"] for r in links]}})
            keys = {"_id": {"$in": list(input_keys)}}
            return revision, dict(
                events=events,
                links=links,
                articles=articles,
                reviews=[],
                catalog=find("catalog", keys),
                extracted=find("extracted", keys),
            )

        return self._transaction(read)


def run(folder):
    if (folder / "direct.lock").exists():
        raise RuntimeError("Simulation switched to direct Gold publication")
    client, db = mongo()
    storage = Medallion()
    if db.name != DB or storage.hdfs.root != ROOT or storage.hdfs.replication != 2:
        raise RuntimeError("Simulation requires its own database and HDFS root")
    store = ForwardStore(db)
    store.initialize()
    db.events.create_index("anchor_published_at")
    if not (folder / "daily.json").exists():
        prepare(folder)
    daily = json.loads((folder / "daily.json").read_text())
    status = folder / "status.json"
    state = json.loads(status.read_text()) if status.exists() else dict(completed={}, processed=0)
    if (
        sum(daily.values()) != N * 10
        or sum(daily[d] for d in state["completed"]) != state["processed"]
    ):
        raise ValueError("Invalid checkpoint")

    def update(stage):
        state.update(state=stage, updated=datetime.now(timezone.utc).isoformat())
        save(status, state)
        print(state["updated"], stage, state.get("day"), state["processed"], flush=True)

    update("ready")
    while not (folder / "go").exists():
        time.sleep(2)
    for day, count in sorted(daily.items()):
        if day in state["completed"]:
            continue
        state["day"] = day
        store.day = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
        update("batch")
        keys, _, _ = publish(storage, folder / (day + ".parquet"), day, count)
        (receipt,) = backfill(store, storage, store.day, store.day + DAY, enrich=False)
        details = confirm(db, storage, day, receipt["revision"], keys)
        state["completed"][day] = dict(**receipt, **details)
        state["processed"] += count
        update("committed")
    counts = {
        k: db[k].count_documents({})
        for k in ("catalog", "articles", "links", "reviews", "events", "extracted")
    }
    if counts["catalog"] != N * 10 or counts["articles"] != counts["links"] + counts["reviews"]:
        raise ValueError("Incomplete simulated Gold")
    state["counts"] = counts
    update("complete")
    client.close()


if __name__ == "__main__":
    from scripts.simulation.sim_pool import simulation_workers

    with simulation_workers():
        run(Path("/sim"))
