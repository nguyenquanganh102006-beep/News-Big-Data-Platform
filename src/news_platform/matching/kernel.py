"""Run the unchanged A2 matching kernel on an isolated revision snapshot."""

from datetime import date, datetime, timezone
from functools import lru_cache
from importlib.util import module_from_spec, spec_from_file_location
import json
import re
from pathlib import Path
from tempfile import TemporaryDirectory

from news_platform.common import gold
from news_platform.common.metrics import observe_stages
from news_platform.batch.repository import CanonicalRepository
from news_platform.matching.repository import DDL
from news_platform.common.telemetry import ENABLED, stage


TABLES = {
    "articles": ("articles", "article_key"),
    "events": ("accident_events", "event_id"),
    "links": ("event_articles", "article_key"),
    "reviews": ("match_reviews", "article_key"),
}
TIMESTAMPS = {"created_at", "updated_at", "assigned_at", "ingested_at"}
METADATA = {"_id", "revision"} | TIMESTAMPS
LOCATION = ("country", "region", "city", "road", "incident_date", "country_method")


@lru_cache(maxsize=1)
def _profiled_kernel():
    """Keep A2's source checksum and its independent oracle untouched.

    A2 instantiates the repository and service inside its kernel. Load a private
    copy for profiling so neither global class is patched across worker threads.
    """

    class TimedRepository(CanonicalRepository):
        def find_candidates(self, article, config, articles):
            with stage("candidate_retrieval") as metrics:
                candidates = super().find_candidates(article, config, articles)
                metrics["candidates"] = len(candidates)
                return candidates

    class TimedService(gold.MatchingService):
        def decide(self, *args, **kwargs):
            with stage("candidate_scoring"):
                return super().decide(*args, **kwargs)

    spec = spec_from_file_location("news_platform.common._phase7_gold", gold.__file__)
    kernel = module_from_spec(spec)
    spec.loader.exec_module(kernel)
    kernel.CanonicalRepository = TimedRepository
    kernel.MatchingService = TimedService
    return kernel


def portable(value):
    if isinstance(value, datetime):
        return (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        ).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: portable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [portable(item) for item in value]
    return value


def public(row):
    return {key: value for key, value in portable(row).items() if key not in METADATA}


def _seed(path, snapshot):
    repository = CanonicalRepository(path)
    try:
        db = repository.connection
        db.execute(re.sub(r" REFERENCES \w+\(\w+\)", "", DDL))
        for name, (table, _) in TABLES.items():
            records = snapshot.get(name, ())
            if not records:
                continue
            description = db.execute(f"SELECT * FROM {table} LIMIT 0").description
            common = set.intersection(*(set(row) for row in records))
            columns = [
                column[0]
                for column in description
                if column[0] not in METADATA or column[0] in common
            ]
            types = {column[0]: str(column[1]) for column in description}
            values = [
                [
                    json.dumps(row.get(column), ensure_ascii=False)
                    if types[column] == "JSON" and isinstance(row.get(column), (dict, list))
                    else row.get(column)
                    for column in columns
                ]
                for row in records
            ]
            placeholders = ",".join("?" for _ in columns)
            db.raw.executemany(
                f"INSERT INTO {repository_table(table)}({','.join(columns)}) VALUES ({placeholders})",
                values,
            )
            if name == "articles":
                updates = [
                    (row["article_key"], row["field_timestamps"])
                    for row in records
                    if row.get("field_timestamps")
                ]
                if updates:
                    db.raw.executemany(
                        "INSERT INTO canonical_article_updates (article_key,field_timestamps) VALUES (?,?)",
                        updates,
                    )
    finally:
        repository.close()


def repository_table(table):
    from news_platform.batch.repository import TABLES as canonical_names

    return canonical_names[table]


def _enrich(rows):
    """Materialize fields represented by the existing A2 evidence and link schema."""
    languages = {}
    for article in rows["articles"].values():
        evidence = json.loads(article["extraction_payload"])
        for field in (*LOCATION, "language", "publisher_country"):
            article[field] = evidence.get(field)
    for link in rows["links"].values():
        language = rows["articles"][link["article_key"]].get("language")
        if language:
            languages.setdefault(link["event_id"], set()).add(language)
    for event in rows["events"].values():
        evidence = json.loads(event["aggregation_evidence"])
        for field in LOCATION[:-1]:
            selected = next((item for item in evidence.get(field, []) if item.get("selected")), {})
            event[field] = selected.get("value")
            if field == "country":
                event["country_method"] = selected.get("country_method")
        event["languages"] = " | ".join(sorted(languages.get(event["event_id"], ())))


def propose_gold(snapshot, silver, hours, *, settings=None, reconcile=False, revisit=False):
    """Return A2 mutations and retain the source snapshot for revision fencing."""
    if silver.is_empty():
        return {}, {}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "match.duckdb"
        with stage("matching_preparation") as metrics:
            metrics["rows"] = sum(len(snapshot.get(name, ())) for name in TABLES)
            _seed(path, snapshot)
        with stage("matching_apply"), observe_stages(stage):
            kernel = _profiled_kernel() if ENABLED else gold
            kernel.apply_gold(
                path, silver, hours, settings or {}, reconcile=reconcile, revisit=revisit
            )
        return _diff(path, snapshot)


def _diff(path, snapshot):
    with stage("matching_diff"):
        repository = CanonicalRepository(path)
        try:
            rows = {}
            timestamps = dict(
                repository.connection.execute(
                    "SELECT article_key,field_timestamps FROM article_updates"
                ).fetchall()
            )
            for name, (table, identity) in TABLES.items():
                cursor = repository.connection.execute(f"SELECT * FROM {table}")
                columns = [column[0] for column in cursor.description]
                current = {}
                for values in cursor.fetchall():
                    row = portable(dict(zip(columns, values)))
                    if name == "reviews" and row.get("status") != "pending":
                        continue
                    key = row[identity]
                    if key in current:
                        raise RuntimeError(f"Multiple current A2 rows for {name}/{key}")
                    if name == "articles":
                        row["field_timestamps"] = timestamps.get(key)
                    current[key] = row
                rows[name] = current
            _enrich(rows)
            upserts, deletes = {}, {}
            for name, current in rows.items():
                previous = {row["_id"]: public(row) for row in snapshot.get(name, ())}
                upserts[name] = [
                    dict(row, _id=key)
                    for key, row in current.items()
                    if public(row) != previous.get(key)
                ]
                deletes[name] = sorted(previous.keys() - current.keys())
            return upserts, deletes
        finally:
            repository.close()
