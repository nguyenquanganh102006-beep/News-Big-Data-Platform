"""Replay saved accident articles through current extraction and both Gold stores."""

from datetime import datetime, timezone
from pathlib import Path
import json
import os
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.local_orc import write_frame
from news_platform.common.config import atomic_json
from news_platform.config import ArticleLocation
from news_platform.config.extractors import EXTRACT_SCHEMA
from news_platform.dashboard.bilingual import stage, activate
from news_platform.matching.locking import writer_lock
from news_platform.extraction.accident import extract_frame
from scripts.maintenance.publish_bilingual_dashboard import validate

HOME = ROOT / "data_artifacts/geography_publication"


def status(phase, **values):
    atomic_json(
        HOME / "progress.json",
        dict(
            phase=phase,
            pid=os.getpid(),
            updated_at=datetime.now(timezone.utc).isoformat(),
            **values,
        ),
    )
    print(
        f"[Geography publication] {phase} {json.dumps(values, ensure_ascii=False, default=str)}",
        flush=True,
    )


def main():
    HOME.mkdir(parents=True, exist_ok=True)
    with writer_lock(HOME / "publisher"):
        pointer = ROOT / "data_artifacts/dashboard_current.json"
        original = json.loads(pointer.read_text(encoding="utf-8"))
        snapshot = ROOT / "data_artifacts" / original["path"]
        catalog = pl.read_parquet(snapshot / "articles.parquet")
        scope = catalog.filter(pl.col("accident_label") == "accident")
        status("extracting", input_snapshot=original["path"], total=scope.height, completed=0)
        frames = []
        for start in range(0, scope.height, 100):
            chunk = scope.slice(start, 100)
            known = chunk.filter(
                (pl.col("language") == "vi")
                & (pl.col("article_location_status") == "ok")
                & pl.col("province").is_not_null()
            )
            ordinary = chunk.filter(~pl.col("article_key").is_in(known["article_key"].implode()))
            if ordinary.height:
                frames.append(extract_frame(ordinary))
            if known.height:
                locations = [
                    ArticleLocation(
                        "ok",
                        province=r["province"],
                        text=r.get("article_location_text"),
                        url=r.get("article_location_url"),
                    )
                    for r in known.iter_rows(named=True)
                ]
                frames.append(extract_frame(known, locations))
            status("extracting", total=scope.height, completed=min(start + 100, scope.height))
        extracted = pl.concat(frames, how="diagonal_relaxed")
        assert (
            extracted.height == scope.height and extracted["article_key"].n_unique() == scope.height
        )
        run = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_") + uuid4().hex[:8]
        silver = ROOT / "data/silver/geography" / run
        silver.mkdir(parents=True)
        write_frame(extracted, silver / "extracted.orc")
        fresh = (
            extracted.select("article_key", *EXTRACT_SCHEMA)
            .rename({f: f + "__geo" for f in EXTRACT_SCHEMA})
            .with_columns(pl.lit(True).alias("__geo_updated"))
        )
        merged = catalog.join(fresh, on="article_key", how="left", maintain_order="left")
        merged = merged.with_columns(
            [
                pl.when(pl.col("__geo_updated").fill_null(False))
                .then(pl.col(f + "__geo"))
                .otherwise(pl.col(f) if f in catalog.columns else pl.lit(None, dtype=dtype))
                .cast(dtype)
                .alias(f)
                for f, dtype in EXTRACT_SCHEMA.items()
            ]
        ).drop("__geo_updated", *[f + "__geo" for f in EXTRACT_SCHEMA])
        # Raw history, scope labels, dedup evidence and row identities cannot
        # change during an extraction refresh.
        assert merged.height == catalog.height
        for column in catalog.columns:
            if column not in EXTRACT_SCHEMA and not merged[column].equals(catalog[column]):
                raise ValueError(f"Extraction refresh changed immutable input column: {column}")
        input_path = silver / "catalog.orc"
        write_frame(merged, input_path)
        methods = (
            extracted.filter(~pl.col("is_duplicate")).group_by("country_method").len().to_dicts()
        )
        del catalog, scope, extracted, merged, fresh, frames
        status(
            "matching",
            input_snapshot=original["path"],
            catalog=str(input_path),
            country_methods=methods,
        )
        stage_file, manifest = stage(catalog_path=input_path)
        manifest["geography_refresh"] = dict(
            input_snapshot=original["path"],
            country_methods=methods,
            extraction_catalog=str(input_path),
            article_body_requests=0,
            policy="Article geography first; unresolved compatible countries use an explicitly assumed publisher default.",
            transport="Offline replay of saved Silver through shared extraction, batch matching and provisional past-only matching.",
        )
        manifest["coverage"] = (
            "Saved VI/EN history re-extracted and rebuilt into batch and provisional Gold; publisher country assumptions retain provenance."
        )
        atomic_json(stage_file, manifest)
        status("validating", staged_manifest=str(stage_file))
        validate(stage_file)
        # Do not supersede a concurrent publication based on stale history.
        if json.loads(pointer.read_text(encoding="utf-8"))["path"] != original["path"]:
            raise ValueError(
                "Dashboard changed during refresh; validated result retained without activation"
            )
        manifest = activate(stage_file)
        status(
            "published",
            snapshot=manifest["path"],
            pipeline_counts=manifest["pipeline_counts"],
            validation=manifest["validation"],
        )


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        status("failed", error=f"{type(error).__name__}: {error}")
        raise
