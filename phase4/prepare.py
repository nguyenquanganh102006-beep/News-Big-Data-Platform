"""Pin the existing bilingual Silver extraction. No live database or network access."""
import csv
from hashlib import sha256
import json
import os
from pathlib import Path

os.environ.setdefault("POLARS_MAX_THREADS", "1")
import polars as pl


ROOT = Path(__file__).resolve().parents[1]
RUN = "20261201_101702_b5297a0d"
SOURCE = ROOT / "data/silver/bilingual" / RUN / "extracted.parquet"
EXPECTED = "c06ab5bb24bcce3b21b73732912a30be3210732ffba617d218a327ea9b68399a"
ARCHIVE = ROOT / "data_artifacts"
TARGET = ARCHIVE / "phase4"
LOCK = Path(__file__).with_name("manifest.json")


def inventory(name):
    with (ROOT / "docs/benchmark/phase_0_1" / name).open(encoding="utf-8-sig", newline="") as src:
        return list(csv.DictReader(src))


def provenance():
    # A publication can advance independently of this benchmark. Prefer the
    # pinned snapshot even when the current dashboard has already moved on.
    archived = ARCHIVE / "dashboard_snapshots" / f"bilingual_{RUN}" / "manifest.json"
    meta = json.loads((archived if archived.exists() else ARCHIVE / "dashboard_current.json").read_bytes())
    if meta["run_id"] != RUN or not meta["validation"]["ready"]:
        raise ValueError("Missing validated bilingual snapshot for the pinned extraction")
    stats = meta["pipeline_counts"]
    storage = {r["group"]: int(r["parquet_rows"]) for r in inventory("storage.csv")}
    db = {r["table_name"]: int(r["rows"]) for r in inventory("duckdb_inventory.csv")
          if r["path"].startswith(f"data/gold/bilingual/{RUN}/")}
    result = dict(
        run_id=RUN, architecture=meta["architecture"],
        bronze_inventory=dict(
            source="docs/benchmark/phase_0_1", scope="All Bronze at the Phase 0.1 census, including later imports",
            parquet_rows=storage["bronze_total"], discovery_rows=storage["discovery"],
            valid_distinct_urls=int(inventory("volume.csv")[0]["n"]),
            urls_shared_with_snapshot=int(inventory("layer_overlap.csv")[0]["matched_bronze"])),
        snapshot_rss_refresh={k: meta["rss_refresh"][k] for k in ("crawled_records", "new_unique")},
        silver=stats["silver"], filter=stats["filter"], extraction=stats["extraction"])
    for layer, field in (("canonical", "gold"), ("provisional", "streaming")):
        data = stats[field]
        result[layer] = dict(
            **{k: data[k] for k in ("articles", "events", "event_articles", "pending_reviews")},
            linked_articles_per_event=data["event_articles"]/data["events"],
            all_articles_per_event=data["articles"]/data["events"],
            article_updates=db[layer+"_article_updates"], article_revisions=db[layer+"_article_revisions"])
    return result


def distribution(series):
    labels = series.fill_null("(missing)").value_counts().sort(series.name)
    return dict(labels.iter_rows())


def profile(frame):
    ordered = "\n".join(frame["article_key"]).encode()
    return dict(rows=frame.height, ordered_keys_sha256=sha256(ordered).hexdigest(),
                first_utc=frame["pub_date"].min().isoformat(), last_utc=frame["pub_date"].max().isoformat(),
                province=distribution(frame["province"]), language=distribution(frame["language"]),
                month_utc=distribution(frame["pub_date"].dt.strftime("%Y-%m")))


def write_once(path, payload):
    if path.exists():
        if sha256(path.read_bytes()).digest() != sha256(payload).digest():
            raise ValueError(f"Conflicting pinned artifact: {path.name}")
    else:
        with path.open("xb") as dest:
            dest.write(payload)


def main():
    source = SOURCE.read_bytes()
    if sha256(source).hexdigest() != EXPECTED:
        raise ValueError("Unexpected extraction checksum")
    snapshot = provenance()
    frame = pl.read_parquet(source)
    if (frame["article_key"].n_unique() != frame.height or frame["article_key"].null_count()
            or frame["pub_date"].null_count()):
        raise ValueError("Article identity or time missing/ambiguous")
    eligible = frame.filter((pl.col("accident_label") == "accident") & ~pl.col("is_duplicate")).sort(
        "pub_date", "article_key")
    excluded = frame.height - eligible.height
    if (eligible.height != snapshot["extraction"]["input_matching"]
            or excluded != snapshot["extraction"]["stored_reference_rows"] or excluded != frame["is_duplicate"].sum()):
        raise ValueError("Extraction disagrees with the published snapshot")
    smoke = eligible.head(100)
    from io import BytesIO
    buffer = BytesIO()
    smoke.write_parquet(buffer, compression="snappy")
    small = buffer.getvalue()
    manifest = dict(source=SOURCE.relative_to(ROOT).as_posix(), sha256=EXPECTED, rows=frame.height,
                    eligible_rows=eligible.height, excluded_duplicate_rows=excluded, synthetic_rows=0,
                    smoke_sha256=sha256(small).hexdigest(), smoke_rows=smoke.height,
                    order=["pub_date", "article_key"], eligible=profile(eligible), smoke=profile(smoke),
                    published_snapshot=snapshot)
    if LOCK.exists() and json.loads(LOCK.read_bytes()) != manifest:
        raise ValueError("Fixture differs from manifest.json. Reproduce with the pinned Polars version.")
    TARGET.mkdir(parents=True, exist_ok=True)
    write_once(TARGET / "silver.parquet", source)
    write_once(TARGET / "smoke.parquet", small)
    if not LOCK.exists():
        write_once(LOCK, (json.dumps(manifest, ensure_ascii=False, sort_keys=True, indent=2)+"\n").encode())
    print(f"Verified {frame.height} Silver rows, {eligible.height} eligible, {smoke.height} smoke rows")


if __name__ == "__main__":
    main()
