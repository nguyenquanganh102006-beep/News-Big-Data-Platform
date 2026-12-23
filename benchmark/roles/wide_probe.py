"""Crash midway through a projection update. Verify the old reader and both W3 branches."""
from contextlib import closing
import json
import os
from pathlib import Path
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
import duckdb
from a2.config import atomic_json
from experiment import current, digest
from serving_snapshot import export_duckdb
from wide_facts import project, publish, sizes, stage, verify


def synthetic(home, version):
    path = home / f"v{version}.duckdb"
    with duckdb.connect(str(path)) as db:
        db.execute("""CREATE TABLE canonical_events(event_id VARCHAR, province VARCHAR,
                   first_published_at TIMESTAMPTZ, total_fatalities INTEGER, total_injuries INTEGER,
                   article_count INTEGER)""")
        db.execute("""INSERT INTO canonical_events VALUES
                   ('event-a','Hà Nội','2026-02-28 18:00:00+00',NULL,2,1),
                   ('event-b',NULL,NULL,0,NULL,1)""")
        db.execute("CREATE TABLE canonical_event_articles(event_id VARCHAR, article_key VARCHAR, decision VARCHAR)")
        db.execute("INSERT INTO canonical_event_articles VALUES ('event-a','a','link'), ('event-b','b','link')")
        db.execute("CREATE TABLE canonical_match_reviews(review_id VARCHAR, status VARCHAR, article_key VARCHAR)")
        db.execute("INSERT INTO canonical_match_reviews VALUES('r','pending','c')")
        if version == 2:
            db.execute("UPDATE canonical_events SET total_fatalities=1, article_count=2 WHERE event_id='event-a'")
            db.execute("INSERT INTO canonical_event_articles VALUES ('event-a','c','link')")
            db.execute("UPDATE canonical_match_reviews SET status='resolved'")
    export_duckdb(path, home / f"v{version}", "canonical_")


def crash(store, home):
    synthetic(home, 1)
    synthetic(home, 2)
    manifest, data = project(home / "v1")
    first, partial = uuid4().hex, uuid4().hex
    stage(store, first, manifest, data)
    pointer, _ = publish(store, first, manifest, data, home / "v1.duckdb")
    changed, facts = project(home / "v2")
    stage(store, partial, changed, facts, interrupt=True)
    atomic_json(home / "interrupted.json", dict(previous=pointer, first=first, partial=partial))
    os._exit(73)


def recovery(store, home):
    state = json.loads((home / "interrupted.json").read_bytes())
    old, partial, prev = state["first"], state["partial"], state["previous"]
    manifest, data = project(home / "v1")
    changed, new = project(home / "v2")
    assert store.get("current:canonical_") == prev
    verify(store, old, manifest, data, home / "v1.duckdb")
    for table in ("facts", "events_by_day", "articles_by_event"):
        pk = new[table][0][0]
        expected = [(sk, value) for bucket, sk, value in new[table] if bucket == pk]
        assert list(store.read(table, partial, pk)) == ([] if table == "articles_by_event" else expected)
    try:
        publish(store, partial, changed, new, home / "v2.duckdb", prev)
    except ValueError as exc:
        assert "Incomplete generation" in str(exc)
    else:
        raise AssertionError("Incomplete snapshot was published")
    current_id = uuid4().hex
    stage(store, current_id, changed, new)
    current_pointer, _ = publish(store, current_id, changed, new, home / "v2.duckdb", prev)
    try:
        publish(store, old, manifest, data, home / "v1.duckdb", prev)
    except ValueError as exc:
        assert "Stale publication" in str(exc)
    else:
        raise AssertionError("Stale writer replaced new generation")
    assert store.get("current:canonical_") == current_pointer
    return current_pointer


def check(store, home, exp, origin, reopen):
    prior = json.loads((home / "verified.json").read_bytes()) if reopen else {}
    previous = recovery(store, home) if not reopen else None
    fixtures = exp / "serving_fixtures" / origin
    info = json.loads((fixtures / "fixture_validation.json").read_bytes())
    report = dict(status="passed", version=store.version, branches={}, reopened=reopen)
    for mode in ("canonical", "provisional"):
        directory = fixtures / mode
        assert digest(directory / "manifest.json") == info["modes"][mode]["manifest_sha256"]
        manifest, data = project(directory)
        db = exp / "runs" / origin / (mode + ".duckdb")
        if reopen:
            pointer = store.get("current:" + manifest["namespace"])
            assert pointer == prior["branches"][mode]["pointer"]
            reads = verify(store, json.loads(pointer)["generation"], manifest, data, db)
            writes = {}
        else:
            generation = uuid4().hex
            writes = stage(store, generation, manifest, data)
            pointer, reads = publish(store, generation, manifest, data, db, previous if mode == "canonical" else None)
        report["branches"][mode] = dict(sizes(data), pointer=pointer, writes_s=writes, reads_s=reads)
    atomic_json(home / ("reopened.json" if reopen else "verified.json"), report)


if __name__ == "__main__":
    exp = current(sys.argv[1]).resolve()
    engine, trial, origin, phase = sys.argv[2:]
    home = (exp / (engine + "_checks") / trial).resolve()
    assert home.parent == exp / (engine + "_checks") and Path(origin).name == origin
    if engine == "cassandra":
        from serving_cassandra import CassandraStore as Store
    elif engine == "hbase":
        from serving_hbase import HBaseStore as Store
    else:
        raise ValueError("Unknown backend")
    with closing(Store("role_" + trial.split("-")[-1], create=phase=="crash")) as store:
        if phase == "crash":
            crash(store, home)
        elif phase in ("verify", "reopen"):
            check(store, home, exp, origin, phase == "reopen")
        else:
            raise ValueError("Unexpected phase")
