"""Fast private DuckDB staging for the pinned, offline V4 history container only."""

import json
import os
import re
from time import perf_counter
from pathlib import Path


def bulk_seed(kernel, path, snapshot):
    """Keep canonical DDL, input order and default columns. Never write to the source."""
    import pyarrow as pa

    start = perf_counter()
    repository = kernel.CanonicalRepository(path)
    db = repository.connection
    raw = db.raw
    try:
        raw.execute("SET threads=1")
        raw.execute("BEGIN")
        db.execute(re.sub(r" REFERENCES \w+\(\w+\)", "", kernel.DDL))
        for name, (table, _) in kernel.TABLES.items():
            rows = snapshot.get(name, ())
            if not rows:
                continue
            schema = db.execute(f"SELECT * FROM {table} LIMIT 0").description
            columns = [
                col
                for col, *_ in schema
                if col not in kernel.METADATA or all(col in r for r in rows)
            ]
            json_cols = {col for col, dtype, *_ in schema if str(dtype) == "JSON"}
            target = kernel.repository_table(table)
            for i in range(0, len(rows), 512):
                chunk = rows[i : i + 512]
                data = {
                    col: [
                        json.dumps(v, ensure_ascii=False)
                        if col in json_cols and isinstance(v, (dict, list))
                        else v
                        for v in (row.get(col) for row in chunk)
                    ]
                    for col in columns
                }
                raw.register("seed_data", pa.table(data))
                raw.execute(f"INSERT INTO {target}({','.join(columns)}) SELECT * FROM seed_data")
                raw.unregister("seed_data")
                if name == "articles":
                    updates = [
                        (r["article_key"], r["field_timestamps"])
                        for r in chunk
                        if r.get("field_timestamps")
                    ]
                    if updates:
                        raw.register(
                            "seed_updates",
                            pa.table({"k": [x[0] for x in updates], "t": [x[1] for x in updates]}),
                        )
                        raw.execute(
                            "INSERT INTO canonical_article_updates(article_key,field_timestamps) SELECT * FROM seed_updates"
                        )
                        raw.unregister("seed_updates")
        raw.execute("COMMIT")
    finally:
        repository.close()
    print(
        "history seed rows",
        sum(len(snapshot.get(k, ())) for k in kernel.TABLES),
        "seconds",
        round(perf_counter() - start, 3),
        flush=True,
    )


def main():
    from functools import partial
    from phase7 import a2_kernel, history_runner

    if (
        os.getenv("PHASE7_MONGO_DB"),
        os.getenv("PHASE7_HDFS_ROOT"),
        os.getenv("HF_HUB_OFFLINE"),
    ) != ("phase7_live", "/a2_live", "1"):
        raise RuntimeError("Expected offline history container")
    checkpoint = json.loads(Path("/history/status.json").read_bytes())
    if (
        checkpoint["contract"] != "phase7-batch-v4"
        or checkpoint["processing"] != history_runner.version()
    ):
        raise RuntimeError("Wrong checkpoint or image")
    a2_kernel._seed = partial(bulk_seed, a2_kernel)
    from a2 import state
    from history_scratch import scratch_class

    # Only the historical process uses this disposable journal. State.ingest
    # and its fingerprint/ordering logic still come from the pinned image.
    state.State = scratch_class(state.State)
    if checkpoint.get("replay_verified") and Path("/history/inventory.json").is_file():
        from phase7 import batch
        from history_groups import HistoryRequests, grouped_execute, install_sparse

        history_runner.requests = HistoryRequests(history_runner.requests)
        install_sparse(batch, history_runner.GoldStore)
        history_runner.execute = partial(grouped_execute, history_runner)
    history_runner.main()


if __name__ == "__main__":
    main()
