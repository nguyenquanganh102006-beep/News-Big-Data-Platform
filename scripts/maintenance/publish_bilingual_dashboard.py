"""Stage, validate and atomically activate the complete saved VI/EN history."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from streamlit.testing.v1 import AppTest
from news_platform.common.local_files import input_path_for
from news_platform.common.local_orc import num_rows
from news_platform.dashboard.bilingual import stage, activate
from news_platform.dashboard.data import read_database, discover_datasets
from news_platform.dashboard.accidents import filter_events
from news_platform.common.config import atomic_json
from news_platform.preprocessing.history_urls import invalid_history_url


def validate(stage_file):
    path = Path(stage_file)
    manifest = json.loads(path.read_text(encoding="utf-8"))
    archive = ROOT / "data_artifacts"
    generation = archive / manifest["path"]
    catalog = pl.read_parquet(generation / "articles.parquet")
    assert catalog.height == manifest["articles"] == catalog["article_key"].n_unique()
    assert catalog["language"].is_in(["en", "vi"]).all()
    assert not any(
        invalid_history_url(link) == "non_article_resource" for link in catalog["link"]
    ), "Resource URL mixed into article catalog"
    old_root = next(iter(discover_datasets(ROOT / "data").values()))
    if (old_root / "articles.parquet").is_file():
        old = pl.read_parquet(old_root / "articles.parquet")
        # Resource rows from a superseded parser remain in immutable raw/audit
        # snapshots, but are not articles that a corrected publication must keep.
        old = old.filter(
            pl.Series([invalid_history_url(link) != "non_article_resource" for link in old["link"]])
        )
        assert set(old["article_key"]) <= set(catalog["article_key"]), (
            "Historical rows would be lost"
        )
    batch = read_database(generation / "gold/batch/canonical.duckdb")
    stream = read_database(generation / "gold/streaming/provisional.duckdb")
    counts = manifest["pipeline_counts"]
    assert len(batch["events"]) == counts["gold"]["events"]
    assert len(stream["events"]) == counts["streaming"]["events"]
    known = set(
        catalog.filter((pl.col("accident_label") == "accident") & ~pl.col("is_duplicate"))[
            "article_key"
        ]
    )
    assert set(batch["articles"]["article_key"]) == known
    assert set(stream["articles"]["article_key"]) == known
    # Earlier build processes may have loaded the old metadata label. Correct
    # accounting only: archived out-of-scope references are not extraction input.
    stored = num_rows(input_path_for(Path(manifest["silver_catalog"]).with_name("extracted.orc")))
    counts["extraction"].update(
        records=len(known), input_matching=len(known), stored_reference_rows=stored - len(known)
    )
    counts["streaming"]["receipts"] = (
        manifest.get("matching", {}).get("stream", {}).get("receipts", catalog.height)
    )
    atomic_json(generation / "manifest.json", manifest)
    expected = len(batch["events"])
    with patch(
        "news_platform.dashboard.accidents.discover_datasets", return_value={"preview": generation}
    ):
        app = AppTest.from_file(
            str(ROOT / "src/news_platform/dashboard/app.py"), default_timeout=90
        ).run()
        assert not app.exception, str(app.exception)
        assert app.metric[0].value == f"{expected:,}"
        control = next(w for w in app.multiselect if w.label == "Ngôn ngữ nguồn tin")
        control.set_value(["en"]).run()
        assert not app.exception, str(app.exception)
        assert app.metric[0].value == f"{len(filter_events(batch['events'], languages=['en'])):,}"
        next(w for w in app.multiselect if w.label == "Ngôn ngữ nguồn tin").set_value([]).run()
        next(w for w in app.selectbox if w.label == "Kho tai nạn").set_value(
            "streaming/provisional.duckdb"
        ).run()
        assert not app.exception, str(app.exception)
        assert app.metric[0].value == f"{len(stream['events']):,}"
    manifest["validation"] = {
        "ready": True,
        "validated_at": datetime.now(timezone.utc).isoformat(),
        "history_preserved": True,
        "catalog_rows": catalog.height,
        "confirmed_gold_articles": len(known),
        "batch_events": expected,
        "stream_events": len(stream["events"]),
        "ui_default_all_history": True,
        "ui_english_filter": True,
        "ui_stream_switch": True,
    }
    atomic_json(path, manifest)
    atomic_json(generation / "manifest.json", manifest)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--activate", type=Path, help="Validate and activate an existing staged generation"
    )
    args = parser.parse_args()
    if args.activate:
        stage_file = args.activate
    else:
        stage_file, _ = stage()
    manifest = validate(stage_file)
    activate(stage_file)
    print(
        json.dumps(
            {
                "snapshot": manifest["path"],
                "validation": manifest["validation"],
                "pipeline_counts": manifest["pipeline_counts"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
