"""P3 typed facts and query projections shared by wide-column experiments."""
from collections import defaultdict
from datetime import timezone, timedelta
import json
import time

import duckdb
from serving_couchdb import fixture, manifest_hash
from serving_snapshot import canonical, decode_cell, file_digest


INDEX = ("events_by_day", "events_by_province_month", "articles_by_event", "reviews_by_status")
ZONE = timezone(timedelta(hours=7))


def project(directory):
    manifest, tables = fixture(directory)
    data = {"facts": [], **{name: [] for name in INDEX}}
    for spec, rows in zip(manifest["objects"], tables):
        table = spec["name"][len(manifest["namespace"]):]
        columns = {field["name"]: i for i, field in enumerate(spec["columns"])}
        for i, row in enumerate(rows):
            data["facts"].append((canonical([table, i//256]), f"{i:012d}", canonical(row)))
            def field(key):
                return decode_cell(row[columns[key]])
            if table == "events":
                stamp = field("first_published_at")
                if stamp is not None and stamp.tzinfo is None:
                    raise ValueError("Expected a timezone-aware publication timestamp")
                day = stamp.astimezone(ZONE).date().isoformat() if stamp else None
                payload = canonical([field("total_fatalities"), field("total_injuries"), field("article_count")])
                data["events_by_day"].append((canonical([day]), field("event_id"), payload))
                data["events_by_province_month"].append((
                    canonical([field("province"), day[:7] if day else None]), field("event_id"), payload))
            elif table == "event_articles":
                data["articles_by_event"].append((canonical([field("event_id")]), field("article_key"),
                                                  canonical(field("decision"))))
            elif table == "match_reviews":
                data["reviews_by_status"].append((canonical([field("status")]), field("review_id"),
                                                  canonical(field("article_key"))))
    for name, rows in data.items():
        if len({(pk, sk) for pk, sk, _ in rows}) != len(rows):
            raise ValueError("Projection would overwrite rows: " + name)
        rows.sort()
    return manifest, data


def sql_reference(source, manifest):
    prefix = manifest["namespace"]
    if prefix not in ("canonical_", "provisional_") or file_digest(source) != manifest["source_sha256"]:
        raise ValueError("Unexpected Gold source")
    with duckdb.connect(str(source), read_only=True) as db:
        db.execute("SET TimeZone='Asia/Ho_Chi_Minh'")
        projections = {}
        for table, partition in [
            ("events_by_day", "strftime(first_published_at,'%Y-%m-%d')"),
            ("events_by_province_month", "province,strftime(first_published_at,'%Y-%m')"),
        ]:
            rows = db.execute(f"""SELECT {partition},event_id,total_fatalities,total_injuries,
                               article_count FROM {prefix}events""").fetchall()
            projections[table] = sorted((canonical(row[:-4]), row[-4], canonical(row[-3:])) for row in rows)
        for table, stmt in [
            ("articles_by_event", f"SELECT event_id,article_key,decision FROM {prefix}event_articles"),
            ("reviews_by_status", f"SELECT status,review_id,article_key FROM {prefix}match_reviews"),
        ]:
            projections[table] = sorted((canonical([pk]), sk, canonical(value))
                                        for pk, sk, value in db.execute(stmt).fetchall())
    return projections


def sizes(data):
    counts = {table: len(rows) for table, rows in data.items()}
    logical = {table: sum(len(value.encode("utf8")) for row in rows for value in row)
               for table, rows in data.items()}
    return dict(counts=counts, partitions={t: len({p for p, _, _ in rows}) for t, rows in data.items()},
                logical_bytes=logical, row_amplification=sum(counts.values())/counts["facts"],
                logical_byte_amplification=sum(logical.values())/logical["facts"])


def stage(store, generation, manifest, data, interrupt=False):
    checksum = manifest_hash(manifest)
    if not store.cas("claim:" + generation, None, checksum):
        raise ValueError("Generation already exists")
    durations = {}
    for table, rows in data.items():
        start = time.perf_counter()
        store.write(table, generation, rows)
        durations[table] = time.perf_counter()-start
        if interrupt and table == "events_by_day":
            return durations
    if not store.cas("manifest:" + generation, None, canonical(manifest)):
        raise ValueError("Manifest already exists")
    return durations


def verify(store, generation, manifest, data, source):
    if (store.get("manifest:" + generation) != canonical(manifest)
            or store.get("claim:" + generation) != manifest_hash(manifest)):
        raise ValueError("Incomplete generation")
    reference = sql_reference(source, manifest)
    reads = {}
    for table, rows in data.items():
        if table != "facts" and rows != reference[table]:
            raise ValueError("Projection differs from DuckDB: " + table)
        grouped = defaultdict(list)
        for pk, sk, value in rows:
            grouped[pk].append((sk, value))
        start = time.perf_counter()
        for pk, expected in grouped.items():
            if list(store.read(table, generation, pk)) != expected:
                raise ValueError("Partition mismatch: " + table)
        reads[table] = time.perf_counter()-start
        if store.count(table, generation) != len(rows):
            raise ValueError("Unexpected additional partition: " + table)
    return reads


def publish(store, generation, manifest, data, source, previous=None):
    reads = verify(store, generation, manifest, data, source)
    name = "current:" + manifest["namespace"]
    version = json.loads(previous)["version"]+1 if previous is not None else 1
    pointer = canonical(dict(generation=generation, version=version, manifest=manifest_hash(manifest)))
    if not store.cas(name, previous, pointer):
        raise ValueError("Stale publication")
    if store.get(name) != pointer:
        raise ValueError("Publication not readable")
    return pointer, reads
