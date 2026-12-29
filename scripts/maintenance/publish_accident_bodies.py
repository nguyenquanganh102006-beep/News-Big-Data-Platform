"""Apply verified body updates only; preserve every other published article."""

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import json
import argparse
from pathlib import Path
import sqlite3
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.local_orc import write_frame
from news_platform.common.config import atomic_json
from news_platform.common.processing import prepare
from news_platform.common.state import signature
from news_platform.config.article_sources import source_language
from news_platform.dashboard.bilingual import stage, activate
from news_platform.matching.locking import writer_lock
from news_platform.preprocessing.content_dedup import _utc
from news_platform.preprocessing.utils import dedup_normalize_article_url, dedup_make_article_key
from news_platform.preprocessing.article_normalization import clean_text
from news_platform.preprocessing.history_urls import invalid_history_url
from scripts.maintenance.crawl_accident_bodies import (
    HOME,
    exported_article,
    promote_summaries,
    export,
)
from scripts.maintenance.publish_bilingual_dashboard import validate


def main(resume_batch=None):
    with writer_lock(HOME / "publisher"):
        archive = ROOT / "data_artifacts"
        manifest = json.loads((archive / "dashboard_current.json").read_text())
        base = pl.read_parquet(archive / manifest["path"] / "articles.parquet")
        with closing(sqlite3.connect(HOME / "queue.sqlite")) as db:
            promote_summaries(db)
            export(db)
            rows = db.execute(
                "SELECT r.payload FROM results r JOIN queue q USING(article_key) WHERE q.status IN ('ok','summary_only','video_summary_only') ORDER BY r.id"
            ).fetchall()
            statuses = dict(db.execute("SELECT status,count(*) FROM queue GROUP BY status"))
        records = [json.loads(payload) for (payload,) in rows]
        lookup = set()
        for value in records:
            lookup.add(value["article"]["article_key"])
            lookup.add(exported_article(value["article"], value["result"])["article_key"])
        original = {
            r["article_key"]: r
            for r in base.filter(pl.col("article_key").is_in(list(lookup))).iter_rows(named=True)
        }
        updates = {}
        changed = []
        before = Counter()
        after = Counter()
        aliases = []
        invalid = base.filter(
            pl.Series([invalid_history_url(url) == "non_article_resource" for url in base["link"]])
        )
        invalid_keys = invalid["article_key"].to_list()
        if invalid.height:
            invalid.write_parquet(HOME / "invalid_resources_archived.parquet")
        for value in records:
            old = value["article"]
            if old["accident_label"] != "accident" or old.get("is_duplicate"):
                raise ValueError("Body update outside requested accident scope")
            incoming = exported_article(old, value["result"])
            key = old["article_key"]
            current = original.get(key) or original.get(incoming["article_key"])
            if current is None:
                if (
                    not value["result"].get("recovered_article_url")
                    or invalid_history_url(old["link"]) != "non_article_resource"
                ):
                    raise ValueError("Original article is missing from current publication")
                current = old
            row = {
                name: incoming.get(name)
                for name in (
                    "source",
                    "title",
                    "description",
                    "content",
                    "link",
                    "pub_date",
                    "language",
                    "body_fetch_status",
                    "body_fetch_url",
                    "body_method",
                    "body_parser_version",
                )
            }
            row["language"] = source_language(row["source"])
            row["pub_date"] = _utc(row["pub_date"])
            row["title"] = clean_text(row["title"])
            row["description"] = clean_text(row["description"])
            row["normalized_url"] = dedup_normalize_article_url(row["link"])
            row["article_key"] = dedup_make_article_key(row["source"], row["normalized_url"])
            if row["article_key"] != key:
                if (
                    not value["result"].get("recovered_article_url")
                    or invalid_history_url(old["link"]) != "non_article_resource"
                ):
                    raise ValueError("Unverified article identity change")
                aliases.append(
                    dict(
                        original_key=key,
                        canonical_key=row["article_key"],
                        original_url=old["link"],
                        canonical_url=row["link"],
                    )
                )
            if value["result"]["status"] != "ok" and current.get("content"):
                row["content"] = current["content"]
                row["body_fetch_status"] = "existing_body_with_summary_update"
            if all(
                str(current.get(f) or "") == str(row.get(f) or "")
                for f in ("title", "description", "content", "pub_date")
            ):
                continue
            row["input_fingerprint"] = signature(row)
            updates[row["article_key"]] = row
            changed.append(row["article_key"])
            before[current["accident_label"]] += 1
        if not updates:
            atomic_json(
                HOME / "publication.json",
                dict(
                    phase="no_changes",
                    statuses=statuses,
                    updated_at=datetime.now(timezone.utc).isoformat(),
                ),
            )
            return
        atomic_json(
            HOME / "publication.json",
            dict(phase="filter_extract", updated_articles=len(updates), statuses=statuses),
        )
        prepared, _ = prepare(
            pl.DataFrame(list(updates.values()), infer_schema_length=None),
            ROOT / "data/silver/accident_bodies",
            enrich=False,
        )
        for row in prepared.iter_rows(named=True):
            after[row["accident_label"]] += 1
        combined = pl.concat(
            [base.filter(~pl.col("article_key").is_in(changed + invalid_keys)), prepared],
            how="diagonal_relaxed",
        )
        if combined["article_key"].n_unique() != combined.height:
            raise ValueError("Body update duplicated published articles")
        if not set(base.filter(~pl.col("article_key").is_in(invalid_keys))["article_key"]) <= set(
            combined["article_key"]
        ):
            raise ValueError("Body update lost a valid published article")
        catalog = ROOT / "data/silver/accident_bodies/merged_catalog.orc"
        write_frame(combined, catalog)
        atomic_json(
            HOME / "publication.json",
            dict(
                phase="matching",
                updated_articles=len(updates),
                classification_before=before,
                classification_after=after,
            ),
        )
        stage_file, published = stage(catalog_path=catalog, resume_batch=resume_batch)
        published["body_enrichment"] = dict(
            scope="previously accident-labelled nonduplicate articles only",
            input_snapshot=manifest["path"],
            updated_articles=len(updates),
            statuses=statuses,
            classification_before=dict(before),
            classification_after=dict(after),
            recovered_article_aliases=aliases,
            invalid_resources_archived=invalid.height,
            bronze="data/bronze/history_2026/<domain>/body_accidents_*.orc",
            transport="Verified Bronze body cache applied to matching Silver by stable article key",
        )
        atomic_json(stage_file, published)
        validate(stage_file)
        activate(stage_file)
        atomic_json(
            HOME / "publication.json",
            dict(
                phase="published",
                snapshot=published["path"],
                updated_articles=len(updates),
                statuses=statuses,
                classification_before=dict(before),
                classification_after=dict(after),
                pipeline_counts=published["pipeline_counts"],
                updated_at=datetime.now(timezone.utc).isoformat(),
            ),
        )
        print(
            json.dumps(
                dict(snapshot=published["path"], updated_articles=len(updates), statuses=statuses),
                ensure_ascii=False,
            ),
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--resume-batch", type=Path)
    args = parser.parse_args()
    try:
        main(resume_batch=args.resume_batch)
    except Exception as error:
        progress = HOME / "publication.json"
        previous = json.loads(progress.read_text(encoding="utf-8")) if progress.is_file() else {}
        atomic_json(
            progress,
            {
                **previous,
                "phase": "failed",
                "error": f"{type(error).__name__}: {error}",
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        raise
