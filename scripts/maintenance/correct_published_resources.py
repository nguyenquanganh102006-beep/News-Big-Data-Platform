"""Archive non-article catalog rows; reuse Gold when no event article changes."""

import json
from pathlib import Path
import shutil
import sys
from datetime import datetime, timezone
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import duckdb
import polars as pl
from news_platform.common.local_files import input_path_for
from news_platform.common.local_orc import read_frame, write_frame
from news_platform.common.config import atomic_json
from news_platform.dashboard.bilingual import copy_immutable, digest, activate
from news_platform.preprocessing.history_urls import invalid_history_url
from scripts.maintenance.publish_bilingual_dashboard import validate


def main():
    archive = ROOT / "data_artifacts"
    old = json.loads((archive / "dashboard_current.json").read_text())
    previous = archive / old["path"]
    catalog = pl.read_parquet(previous / "articles.parquet")
    invalid = catalog.filter(
        pl.Series([invalid_history_url(url) == "non_article_resource" for url in catalog["link"]])
    )
    if invalid.is_empty():
        print("No resource correction needed")
        return
    if invalid.filter(pl.col("accident_label") == "accident").height:
        raise ValueError("Event inputs affected; rebuild matching instead")
    keys = invalid["article_key"].to_list()
    if catalog.filter(pl.col("duplicate_of_article_key").is_in(keys)).height:
        raise ValueError("Duplicate anchors affected; rebuild dedup")
    catalog = catalog.filter(~pl.col("article_key").is_in(keys))
    run = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid4().hex[:8]
    generation = archive / "dashboard_snapshots" / ("bilingual_" + run)
    silver = ROOT / "data/silver/bilingual" / run
    gold = ROOT / "data/gold/bilingual" / run
    for folder in (generation, silver, gold):
        folder.mkdir(parents=True)
    write_frame(invalid, silver / "invalid_resources_archived.orc")
    catalog.write_parquet(generation / "articles.parquet")
    write_frame(catalog, silver / "catalog.orc")
    extracted = input_path_for(Path(old["silver_catalog"]).with_name("extracted.orc"))
    write_frame(read_frame(extracted), silver / "extracted.orc")
    manifest = json.loads(json.dumps(old))
    files = {}
    for mode, name in [("batch", "canonical.duckdb"), ("streaming", "provisional.duckdb")]:
        source = previous / "gold" / mode / name
        destination = gold / name
        if mode == "batch":
            copy_immutable(source, destination)
        else:
            shutil.copy2(source, destination)
            with duckdb.connect(str(destination)) as db:
                db.execute(
                    "DELETE FROM stream_receipts WHERE article_key IN (SELECT unnest(?))", [keys]
                )
                db.execute("CHECKPOINT")
        target = generation / "gold" / mode / name
        target.parent.mkdir(parents=True)
        copy_immutable(destination, target)
        files[mode] = dict(
            path=str(destination), sha256=digest(destination), snapshot_sha256=digest(target)
        )
    unique = catalog.filter(~pl.col("is_duplicate"))
    counts = manifest["pipeline_counts"]
    counts["silver"].update(
        records=catalog.height,
        sources=catalog["source"].n_unique(),
        english=catalog.filter(pl.col("language") == "en").height,
        vietnamese=catalog.filter(pl.col("language") == "vi").height,
    )
    counts["content_dedup"].update(
        input=catalog.height,
        duplicates=catalog.filter(pl.col("is_duplicate")).height,
        retained=unique.height,
    )
    counts["filter"] = {
        label: unique.filter(pl.col("accident_label") == label).height
        for label in ("accident", "uncertain", "not_accident")
    }
    counts["filter"]["records"] = unique.height
    counts["streaming"]["receipts"] = catalog.height
    manifest["matching"]["stream"]["receipts"] = catalog.height
    manifest.update(
        path=generation.relative_to(archive).as_posix(),
        run_id=run,
        articles=catalog.height,
        published_at=datetime.now(timezone.utc).isoformat(),
        silver_catalog=str(silver / "catalog.orc"),
        catalog_sha256=digest(generation / "articles.parquet"),
        gold_files=files,
        validation=dict(ready=False),
        resource_correction=dict(
            rows=invalid.height,
            previous_snapshot=old["path"],
            archive=str(silver / "invalid_resources_archived.orc"),
            event_inputs_unchanged=True,
        ),
    )
    stage_file = archive / "bilingual_gold" / run / "staged.json"
    atomic_json(generation / "manifest.json", manifest)
    atomic_json(stage_file, manifest)
    validate(stage_file)
    activate(stage_file)
    print(
        json.dumps(
            dict(
                articles=catalog.height, removed_resources=invalid.height, snapshot=manifest["path"]
            )
        )
    )


if __name__ == "__main__":
    main()
