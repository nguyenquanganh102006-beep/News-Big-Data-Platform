"""P5 isolated PrestoDB memory connector equivalence on the W3 Gold generation."""
import json
from pathlib import Path
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import digest
from dashboard_queries import workload, execute
from presto_queries import Presto, fingerprint, render, stage
from query_pack import prepare
from serving_snapshot import canonical

IMAGE = "prestodb/presto:0.291"
COMPOSE = ["docker", "compose", "-f", "benchmark/roles/compose.yaml",
           "-f", "benchmark/roles/compose_presto.yaml", "--profile", "presto"]


def compare(db, server):
    event = db.execute("""SELECT event_id FROM event_articles GROUP BY event_id
        ORDER BY count(DISTINCT article_key) DESC, event_id LIMIT 1""").fetchone()[0]
    queries = workload(event)
    expected = execute(db, queries)
    assert len(expected) == 14 and expected["event_articles"]
    report = {}
    for repeat in ("first", "repeat"):
        for name, (sql, params) in queries.items():
            statement = render(sql, params)
            begin = time.perf_counter()
            actual = server.query(statement)
            duration = time.perf_counter() - begin
            if canonical(expected[name]) != canonical(actual):
                raise ValueError("Different Presto answer or order for " + name)
            report.setdefault(name, dict(rows=len(actual), expected_sha256=fingerprint(expected[name]),
                                         sql_sha256=fingerprint(statement)))[repeat] = dict(
                                             seconds=duration, actual_sha256=fingerprint(actual))
    return report


def ready(server):
    import requests
    begin = time.monotonic()
    while True:
        try:
            info = server.client.get("http://serving-presto:8080/v1/info", timeout=4,
                                     allow_redirects=False)
            if info.status_code == 200 and info.json().get("starting") is False:
                break
        except (requests.ConnectionError, requests.Timeout):
            pass
        if time.monotonic() - begin > 240:
            raise TimeoutError("Presto readiness")
        time.sleep(2)
    version = info.json()["nodeVersion"]["version"]
    assert version == "0.291-852eb0d", version
    assert server.query("SELECT 1") == [[1]]
    return version


def worker(exp, origin, trial):
    import duckdb
    from tempfile import TemporaryDirectory
    server = Presto("p5_" + uuid4().hex)
    begin = time.monotonic()
    try:
        version = ready(server)
        report = dict(version=version, readiness_s=time.monotonic()-begin)
        database = exp / "runs" / origin / "canonical.duckdb"
        report["database_sha256"] = digest(database)
        with TemporaryDirectory(dir="/work") as tmp:
            normalized = Path(tmp) / "facts.duckdb"
            report["setup"] = prepare(database, normalized)
            with duckdb.connect(str(normalized), read_only=True) as db:
                db.execute("SET TimeZone='UTC'")
                report["tables"] = stage(db, server)
                report["queries"] = compare(db, server)
        atomic_json(exp / "presto_checks" / trial / "answers.json", report)
    finally:
        server.close()


def validate(result):
    assert len(result["queries"]) == 14 and len(result["tables"]) == 4
    for query in result["queries"].values():
        assert query["first"]["actual_sha256"] == query["repeat"]["actual_sha256"] == query["expected_sha256"]


if __name__ == "__main__":
    from query_service import dispatch
    dispatch("presto", "presto-memory", "Single-node equivalence. Dates and UTC timestamps as ISO strings.",
             COMPOSE, IMAGE, worker, validate)
