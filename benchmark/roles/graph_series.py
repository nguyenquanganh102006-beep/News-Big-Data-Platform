"""Paired W3 relationship query clients. Measure end-to-end fetch, not engine CPU."""
from hashlib import sha256
import json
from pathlib import Path
import random
import re
import sys
from time import perf_counter

from experiment import current, core_fingerprint, digest
from a2.config import atomic_json
from checked_trial import load_checked
from neo4j_graph import Client, SQL_QUERIES, CYPHER_QUERIES, graph_facts, import_graph, validate_graph, wire
from serving_snapshot import canonical

ORIGIN = "P1-bulk-polars-182129-908b15"
SQL = dict(SQL_QUERIES, source_places="""
    SELECT a.source,e.country,e.province,e.city,count(*),count(DISTINCT e.event_id)
    FROM articles a JOIN event_articles l ON a.article_key=l.article_key
    JOIN events e ON e.event_id=l.event_id
    GROUP BY a.source,e.country,e.province,e.city""")
CYPHER = dict(CYPHER_QUERIES, source_places="""
    MATCH (a:RoleBenchArticle {run_id:$run})-[:ROLE_REPORTS {run_id:$run}]->
          (e:RoleBenchEvent {run_id:$run})-[:ROLE_LOCATED_IN {run_id:$run}]->
          (p:RoleBenchPlace {run_id:$run})
    RETURN a.source,p.country,p.province,p.city,count(*),count(DISTINCT e.event_id)""")


def sequence(rep):
    rng = random.Random(20261220+rep)
    for _ in range(21):
        yield rng.sample(sorted(SQL),len(SQL))


def signature(rows):
    ordered = sorted(canonical([wire(v) for v in row]) for row in rows)
    return dict(rows=len(rows),sha256=sha256(canonical(ordered).encode()).hexdigest())


def measure(query, rep):
    samples, answers = [], {}
    for index, names in enumerate(sequence(rep)):
        timings = {}
        for name in names:
            start = perf_counter()
            rows = query(name)
            timings[name] = perf_counter()-start
            result = signature(rows)
            if not rows or answers.setdefault(name,result) != result:
                raise ValueError("Unstable relationship answer: "+name)
        samples.append(dict(index=index,order=names,seconds=timings))
    return dict(answers=answers,first=samples[0],warm=samples[1:])


def worker(exp,token,backend,rep):
    import duckdb
    from query_pack import prepare
    if not re.fullmatch("[0-9a-f]{32}",token) or backend not in ("duckdb","neo4j") or not 1<=rep<=5:
        raise ValueError("Invalid graph trial")
    core = core_fingerprint()
    home = exp/"runs"/ORIGIN
    trial = load_checked(home,core)
    source = home/"canonical.duckdb"
    before = digest(source)
    dbfile = Path("/work")/(token+".duckdb")
    started = perf_counter()
    preparation = prepare(source,dbfile)
    report = dict(backend=backend,rep=rep,origin=ORIGIN,dataset_sha256=trial["dataset_sha256"],
                  source_sha256=before,core_sha256=core,rows=preparation["rows"],
                  normalize_s=perf_counter()-started)
    if backend=="neo4j":
        client = Client()
        started = perf_counter()
        facts = graph_facts(dbfile)
        import_graph(client,facts,token)
        report["graph_build_s"] = perf_counter()-started
        report["validation"] = validate_graph(client,facts,token)
        report.update(measure(lambda name:client.query(CYPHER[name],{"run":token}),rep))
    else:
        with duckdb.connect(str(dbfile),read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            db.execute("SET threads=2")
            report.update(measure(lambda name:db.execute(SQL[name]).fetchall(),rep))
    if digest(source)!=before or core_fingerprint()!=core:
        raise ValueError("Graph source changed")
    atomic_json(exp/"graph_series"/token/f"{backend}_{rep}.json",report)


if __name__=="__main__":
    worker(current(sys.argv[1]).resolve(),sys.argv[2],sys.argv[3],int(sys.argv[4]))
