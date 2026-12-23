"""P5 search parity, visibility and snapshot coherence on the normalized W3 article table."""
from contextlib import closing
from pathlib import Path
import sys
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import digest
from dashboard_queries import workload, execute
from elastic_titles import Titles, TERMS
from query_pack import logical_result, prepare
from serving_snapshot import canonical
from hashlib import sha256

IMAGE = "docker.elastic.co/elasticsearch/elasticsearch:8.17.3"
COMPOSE = ["docker", "compose", "-f", "benchmark/roles/compose.yaml",
           "-f", "benchmark/roles/compose_elastic.yaml", "--profile", "elastic"]


def fingerprint(rows):
    return sha256(canonical(rows).encode()).hexdigest()


def reference(db):
    queries = {name: value for name, value in workload("unused", TERMS).items()
               if name.startswith("title_search_")}
    return list(execute(db, queries).values())


def compare(server, pit, expected):
    results = []
    for term, answer in zip(TERMS, expected, strict=True):
        start = time.perf_counter()
        observed = server.search(pit, term)
        elapsed = time.perf_counter()-start
        if observed != answer:
            raise ValueError("Title results differ for " + repr(term))
        results.append(dict(term=term, rows=len(observed), seconds=elapsed,
                            expected_sha256=fingerprint(answer), actual_sha256=fingerprint(observed)))
    return results


def parity(db, server):
    db.execute("SET TimeZone='UTC'")
    rows = logical_result(db.execute("""SELECT article_key, title, source, published_at
        FROM articles ORDER BY published_at DESC NULLS LAST, article_key""").fetchall())
    result = dict(index=server.build(rows), articles_sha256=fingerprint(rows), changes=[])
    expected = reference(db)
    with server.snapshot() as old:
        result["first"] = compare(server, old, expected)
        result["repeat"] = compare(server, old, expected)
        if server.search(old) != rows:
            raise ValueError("Search document order or content changed")
        key = "__search_probe__"
        initial = [key, "TAI NẠN * ? "+chr(92)+" CRASH", "probe", "2026-12-18 00:00:00+00:00"]
        revised = [key, "Crash update", "probe", None]
        for action, row in (("created", initial), ("updated", revised), ("deleted", revised)):
            if action == "created":
                db.execute("INSERT INTO articles (article_key,title,source,published_at) VALUES (?,?,?,?)", row)
            elif action == "updated":
                db.execute("UPDATE articles SET title=?,published_at=? WHERE article_key=?", [row[1], row[3], key])
            else:
                db.execute("DELETE FROM articles WHERE article_key=?", [key])
            wanted = reference(db)
            start = time.perf_counter()
            change = server.update(row, delete=action=="deleted")
            if change["action"] != action:
                raise ValueError("Search index update sequence differs")
            with server.snapshot() as new:
                first = server.search(new, "crash")
                change["write_to_verified_read_s"] = time.perf_counter()-start
                if first != wanted[1]:
                    raise ValueError("New read saw stale title data")
                change["queries"] = compare(server, new, wanted)
            change["old_snapshot"] = compare(server, old, expected)
            result["changes"].append(change)
    with server.snapshot() as final:
        if server.search(final) != rows:
            raise ValueError("Fixture differs after retraction")
    return result


def worker(exp, origin, trial):
    import duckdb
    database = exp / "runs" / origin / "canonical.duckdb"
    with closing(Titles("w6-"+uuid4().hex)) as server, tempfile.TemporaryDirectory(dir="/work") as tmp:
        start = time.perf_counter()
        version = server.ready()
        report = dict(version=version, readiness_s=time.perf_counter()-start, database_sha256=digest(database))
        normalized = Path(tmp)/"facts.duckdb"
        report["setup"] = prepare(database, normalized)
        with duckdb.connect(str(normalized)) as db:
            report.update(parity(db, server))
        atomic_json(exp / "elastic_checks" / trial / "answers.json", report)


def validate(result):
    assert result["index"]["rows"] == result["setup"]["rows"]["articles"]
    assert result["index"]["rows"] > 0
    assert [change["action"] for change in result["changes"]] == ["created", "updated", "deleted"]
    packs = [result["first"], result["repeat"]]
    for change in result["changes"]:
        packs.extend([change["queries"], change["old_snapshot"]])
        assert [v["actual_sha256"] for v in change["old_snapshot"]] == [
            v["actual_sha256"] for v in result["first"]]
    for pack in packs:
        assert [item["term"] for item in pack] == list(TERMS)
        assert all(item["actual_sha256"] == item["expected_sha256"] for item in pack)


if __name__ == "__main__":
    from query_service import dispatch
    dispatch("elastic", "elasticsearch", "Single-node literal title search with point-in-time reads.",
             COMPOSE, IMAGE, worker, validate)
