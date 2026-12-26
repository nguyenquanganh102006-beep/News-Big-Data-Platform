"""Isolated Kafka smoke test using a read-only sample of local Bronze shards."""
from collections import Counter
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import polars as pl
from a2.config import BOOTSTRAP
from a2.runtime import Runtime
from config.main import DATA_BRONZE_DIR
from dashboard.data import read_database


def sample(limit=256):
    rows = []
    for language, domains in [("vi", ["doisongphapluat.com.vn", "baohatinh.vn", "qdnd.vn", "vietnam.vn"]),
                              ("en", ["timesofindia.indiatimes.com", "hindustantimes.com"])]:
        articles = {}
        for domain in domains:
            folder = Path(DATA_BRONZE_DIR) / "history_2026" / domain
            for file in sorted(folder.glob("backfill500k_*.parquet")):
                frame = pl.read_parquet(file).filter(pl.col("pub_date").str.slice(0, 10).is_in(
                    ["2026-12-24", "2026-12-25"]))
                for row in frame.iter_rows(named=True):
                    if row["language"] == language:
                        articles.setdefault(row["link"], row)
        # Include traffic reports in a mixed sample. Not a prevalence estimate.
        import re
        pattern = re.compile(r"accident|crash|collis|hit by|tai nạn|va chạm|tông xe", re.I)
        def order(row):
            return (not bool(pattern.search(row["title"])), row["link"])
        rows.extend(sorted(articles.values(), key=order)[:limit])
    if len(rows) < 100:
        raise RuntimeError("Need local Bronze history for Dec 24-25, 2026")
    return rows


def main():
    if BOOTSTRAP != "127.0.0.1:39092":
        raise RuntimeError("Set KAFKA_BOOTSTRAP_SERVERS to the isolated 127.0.0.1:39092 broker")
    rows = sample()
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        name = "smoke-" + uuid4().hex
        settings = dict(run_id=name, topic=name, group=name, layout=2, history=True,
                        artifacts=root, bronze=root/"bronze", silver=root/"silver", state=root/"state.duckdb",
                        stream=root/"provisional.duckdb", canonical=root/"canonical.duckdb", outbox=root/"outbox.json")
        folder = settings["bronze"] / "history_2026" / "sample"
        folder.mkdir(parents=True)
        pl.DataFrame(rows, infer_schema_length=None).write_parquet(folder/"sample.parquet")
        runtime = Runtime(settings, enrich=False)
        try:
            producer = runtime.outbox()
            result = runtime.drain(True)
            manifest = result["dashboard"]
            shot = read_database(root/manifest["path"]/"gold"/"merged.duckdb", lightweight=True)
            metrics = json.loads(runtime.metrics.path.read_text())
            assert result["kafka_committed"] == producer["messages"] and metrics["kafka_lag"] == 0
            assert result["counts"]["quarantined"] == 0 and manifest["batch_revision"] == manifest["revision"]
            assert shot["articles"].article_key.is_unique and shot["events"].event_id.is_unique
            assert len(shot["links"]) + len(shot["reviews"]) == len(shot["articles"])
            assert len(shot["events"]) > 0 and runtime.outbox()["messages"] == 0
            assert runtime.materialize(True) is None
            print(json.dumps(dict(sample=Counter(r["language"] for r in rows), sources=len({r["source"] for r in rows}),
                                  counts=manifest["pipeline_counts"], metrics=metrics), default=str))
        finally:
            runtime.close()


if __name__ == "__main__":
    main()
