"""Evaluate extracted Silver locally, or explicitly publish a MongoDB Gold proposal."""

import json
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import polars as pl

from news_platform.common.local_orc import read_frame, write_frame
from news_platform.config import (
    AGGREGATION_VERSION,
    EVENT_EXPORT_DIR,
    EVENT_INPUT_DIR,
    EXTRACT_SOURCES,
    MatchConfig,
)

from .adapter import REQUIRED_ARTICLE_COLUMNS, json_text, prepare_article
from .aggregation import SUMMARY_FIELDS, has_field_conflict
from .service import MatchingService
from .similarity import TextModel
from .snapshot import SnapshotRepository


def load_silver_articles(input_paths):
    # Validate all files/schema/rows before opening a database for writes.
    for path in input_paths.values():
        if not Path(path).is_file():
            raise FileNotFoundError(
                f"Missing extracted Silver articles: {path}. Run extraction first (--step=4)."
            )
    articles, seen = [], {}
    for source, path in sorted(input_paths.items()):
        frame = read_frame(path)
        missing = REQUIRED_ARTICLE_COLUMNS - set(frame.columns)
        if missing:
            raise ValueError(
                f"{path}: missing Silver article columns: {', '.join(sorted(missing))}"
            )
        for index, row in enumerate(frame.iter_rows(named=True)):
            if row["source"] != source:
                raise ValueError(f"{path}: unexpected source in row {index}")
            article = prepare_article(row, reference=f"{path}:row={index}")
            key = article["article_key"]
            if key is not None and key in seen:
                if seen[key] != article["input_fingerprint"]:
                    raise ValueError(f"Conflicting Silver rows for article_key {key}")
                continue
            if key is not None:
                seen[key] = article["input_fingerprint"]
            articles.append(article)
    fallback = datetime.max.replace(tzinfo=timezone.utc)
    return sorted(
        articles,
        key=lambda a: (a["published_at"] or fallback, a["article_key"] or a["input_fingerprint"]),
    )


def _correct(repo, article, previous):
    """Retain known facts when Silver lacks a field and timestamp corrections only."""
    key = article["article_key"]
    stamps = dict(previous.get("field_timestamps") or {})
    for field in (*SUMMARY_FIELDS, "published_at", "url", "title", "description"):
        if (
            not article.get(field)
            and article.get(field) != 0
            and not has_field_conflict(article, field)
        ):
            article[field] = previous.get(field)
        if field in SUMMARY_FIELDS and (
            article.get(field) != previous.get(field)
            or has_field_conflict(article, field) != has_field_conflict(previous, field)
        ):
            stamps[field] = repo.now
    del repo.articles[key]
    repo.insert_article(article)
    repo.articles[key]["field_timestamps"] = json_text(stamps)
    article.update(repo.read_articles([key])[key])


def _export(repo, directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    tables = {
        "articles": (
            [
                dict(row, event_id=repo.links.get(key, {}).get("event_id"))
                for key, row in repo.articles.items()
            ],
            {"article_key": pl.String, "event_id": pl.String},
        ),
        "accident_events": (
            [
                dict(
                    row,
                    list_article_urls=[
                        repo.articles[key]["url"] for key in sorted(repo.by_event[event_id])
                    ],
                )
                for event_id, row in repo.events.items()
            ],
            {"event_id": pl.String, "list_article_urls": pl.List(pl.String)},
        ),
        "event_articles": (
            list(repo.links.values()),
            {"article_key": pl.String, "event_id": pl.String},
        ),
        "match_reviews": (
            list(repo.reviews.values()),
            {"article_key": pl.String, "reasons": pl.String},
        ),
    }
    with TemporaryDirectory(dir=directory) as temp:
        for name, (rows, schema) in tables.items():
            path = Path(temp, name + ".orc")
            frame = (
                pl.DataFrame(rows, infer_schema_length=None)
                if rows
                else pl.DataFrame(schema=schema)
            )
            write_frame(frame, path)
            path.replace(directory / path.name)
        manifest = Path(temp, "manifest.json")
        manifest.write_text(json_text(repo.counts()) + "\n", encoding="utf-8")
        manifest.replace(directory / manifest.name)


def _publish(store, incoming, config):
    """Publish only explicitly requested L2 changes with the A2 batch revision fence."""
    from .kernel import propose_gold

    if any(not a["article_key"] or not a["published_at"] for a in incoming):
        raise ValueError("Publishing requires article keys and publication times")
    records = []
    for article in incoming:
        row = json.loads(article["payload"])
        row.setdefault("accident_label", "accident")
        row.setdefault("is_duplicate", False)
        if row["accident_label"] != "accident" or row["is_duplicate"] is not False:
            raise ValueError("Publishing requires extracted, nonduplicate accident articles")
        records.append(row)
    frame = pl.DataFrame(records, infer_schema_length=None)
    store.initialize()
    revision, snapshot = store.snapshot(input_keys=[])
    changes, removed = propose_gold(
        snapshot, frame, 72, settings={"semantic_model": config.semantic_model}, reconcile=True
    )
    if any(changes.values()) or any(removed.values()):
        revision = store.commit(
            "maintenance-" + str(uuid4()), revision, changes, removed, source="batch"
        )
    return {
        "input": len(incoming),
        "revision": revision,
        "upserts": {name: len(rows) for name, rows in changes.items()},
        "deletes": {name: len(keys) for name, keys in removed.items()},
    }


def run_events(input_paths=None, *, repository=None, export_dir=None, config=None, store=None):
    """Local mode is isolated unless a caller passes an explicit MongoDB GoldStore."""
    if store is not None and (repository is not None or export_dir is not None):
        raise ValueError("MongoDB publication and local evaluation are mutually exclusive")
    paths = (
        input_paths
        if input_paths is not None
        else {source: EVENT_INPUT_DIR / f"{source}.orc" for source in EXTRACT_SOURCES}
    )
    incoming = load_silver_articles(paths)
    config = config or MatchConfig()
    if store is not None:
        return _publish(store, incoming, config)
    service = MatchingService(config)
    # Apply to a private copy first. Failed matching must not mutate a replay.
    repo = deepcopy(repository) if repository is not None else SnapshotRepository({})
    repo.now = datetime.now(timezone.utc)
    repo.past_only = False
    stats = dict(
        input=len(incoming),
        new_event=0,
        matched=0,
        needs_review=0,
        already_processed=0,
        changed_input=0,
        updated_unassigned=0,
        updated_assigned=0,
        refreshed_events=0,
    )
    stored = repo.read_articles()
    affected = {
        key
        for key, event in repo.events.items()
        if event["aggregation_version"] != AGGREGATION_VERSION
    }
    pending = []
    for article in incoming:
        key = article["article_key"]
        if key is None:
            # Preserve invalid inputs for local review only. Never create a Gold identity.
            repo.reviews["invalid:" + article["input_fingerprint"]] = dict(
                article_key=None,
                status="pending",
                input_payload=article["payload"],
                source_reference=article["reference"],
                reasons=json_text(article["reasons"]),
            )
            stats["needs_review"] += 1
            continue
        repo.reviews.pop(key, None)
        if key in stored:
            if stored[key]["input_fingerprint"] != article["input_fingerprint"]:
                _correct(repo, article, stored[key])
                stored[key] = article
                if key in repo.links:
                    affected.add(repo.links[key]["event_id"])
                    stats["updated_assigned"] += 1
                    continue
                stats["updated_unassigned"] += 1
            elif key in repo.links:
                stats["already_processed"] += 1
                continue
        else:
            repo.insert_article(article)
            stored[key] = article
        pending.append(article)
    for event_id in sorted(affected):
        repo.refresh_event(event_id, stored)
    stats["refreshed_events"] = len(affected)
    model = TextModel(
        [a["text"] for a in stored.values()],
        semantic_model=config.semantic_model,
        cache_dir=config.semantic_cache_dir,
    )
    for article in pending:
        decision = service.decide(article, repo, stored, model)
        kind = decision["decision"]
        stats[kind] += 1
        if kind == "needs_review":
            repo.save_review(article, decision)
        else:
            event_id = repo.save_assignment(article, decision, service.config_id, model.fingerprint)
            repo.refresh_event(event_id, stored)
    stats["database"] = repo.counts()
    if repository is not None:
        repository.__dict__.update(vars(repo))
    _export(repo, export_dir if export_dir is not None else EVENT_EXPORT_DIR)
    print("[Events] " + json_text(stats))
    return stats


if __name__ == "__main__":
    import argparse

    from .cli import add_matching_arguments, matching_config

    parser = argparse.ArgumentParser(description=__doc__)
    add_matching_arguments(parser)
    parser.add_argument("--mongo-uri")
    parser.add_argument("--mongo-database")
    parser.add_argument("--export-dir", type=Path)
    args = parser.parse_args()
    if bool(args.mongo_uri) != bool(args.mongo_database):
        parser.error("Specify both --mongo-uri and --mongo-database")
    if args.mongo_uri:
        from pymongo import MongoClient

        from news_platform.database.gold import GoldStore

        with MongoClient(args.mongo_uri) as client:
            result = run_events(
                store=GoldStore(client[args.mongo_database]),
                export_dir=args.export_dir,
                config=matching_config(args),
            )
            print(json_text(result))
    else:
        run_events(export_dir=args.export_dir, config=matching_config(args))
