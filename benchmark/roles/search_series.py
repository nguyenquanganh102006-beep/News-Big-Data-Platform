"""W3 literal title search with one isolated snapshot per seven-term pack."""
from contextlib import closing, contextmanager, ExitStack
import json
import math
from pathlib import Path
import random
import sys
import tempfile
from time import perf_counter
from uuid import uuid4

from experiment import current, core_fingerprint, digest, freeze_harness
from a2.config import atomic_json
from checked_trial import load_checked
from dashboard_queries import workload
from elastic_probe import COMPOSE, IMAGE, TERMS, Titles, fingerprint, reference
from query_pack import logical_result, prepare
from w6_sql import ORIGIN

SCOPE = "W3 literal searches. DuckDB embedded versus Elasticsearch HTTP with PIT. One reader. No ranking."


def jobs():
    result = []
    for rep in range(1,6):
        for backend in (("duckdb","elastic") if rep%2 else ("elastic","duckdb")):
            remote = backend=="elastic"
            result.append(dict(name=f"search_{backend}_r{rep}",kind="host" if remote else "worker",
                args=["benchmark/roles/search_series.py","@host_experiment" if remote else "@container_experiment",
                      ORIGIN,"host" if remote else "local",str(rep)],
                output=dict(directory="elastic_checks" if remote else "search_checks",
                    file="elastic_validation.json" if remote else "search_validation.json",
                    expected=dict(candidate=backend,repetition=rep,origin_trial=ORIGIN,queries_equal=True,
                                  fixture_unchanged=True,production_pointer_unchanged=True,business_source_unchanged=True))))
    return result


def order(rep):
    rng = random.Random(20261220+rep)
    for _ in range(21):
        yield rng.sample(range(len(TERMS)),len(TERMS))


@contextmanager
def transaction(reader):
    with closing(reader.cursor()) as connection:
        connection.execute("SET TimeZone='UTC'")
        connection.execute("BEGIN")
        try:
            yield connection
        finally:
            connection.execute("ROLLBACK")


def validate(result):
    times = result["packs"]
    if len(times)!=21 or len(result["answers"])!=len(TERMS):
        raise ValueError("Incomplete search trial")
    for sample,indices in zip(times,order(result["repetition"])):
        seconds = sample["seconds"]
        if (indices!=sample["order"] or len(seconds)!=len(TERMS)
                or any(t<=0 or not math.isfinite(t) for t in seconds)
                or not sum(seconds)<=sample["wall_s"]<math.inf or sample["answers"]!=result["answers"]):
            raise ValueError("Invalid search pack")
    if [item["action"] for item in result["changes"]]!=["created","updated","deleted"]:
        raise ValueError("Invalid search update sequence")
    for change in result["changes"]:
        if (not 0<change["visible_s"]<math.inf or change["old"]!=result["answers"]
                or change["fresh"]!=change["expected"]):
            raise ValueError("Search snapshot mismatch")
    added,updated,removed = [item["fresh"] for item in result["changes"]]
    if (removed!=result["answers"] or updated==added or removed in (added,updated)):
        raise ValueError("Search mutation had no observable effect")


def exercise(db,reader,server,rep):
    queries = workload("unused",TERMS)
    def search(snapshot,index):
        if server is not None:
            return server.search(snapshot,TERMS[index])
        sql,params = queries[f"title_search_{index}"]
        return logical_result(snapshot.execute(sql,params).fetchall())
    def snapshot():
        return server.snapshot() if server is not None else transaction(reader)
    def answers(handle):
        return [fingerprint(search(handle,i)) for i in range(len(TERMS))]
    expected = [fingerprint(rows) for rows in reference(db)]
    result = dict(repetition=rep,answers=expected,packs=[],changes=[])
    for indices in order(rep):
        durations,values = [0.]*len(TERMS),[None]*len(TERMS)
        started = perf_counter()
        with snapshot() as handle:
            for i in indices:
                start = perf_counter()
                values[i] = search(handle,i)
                durations[i] = perf_counter()-start
        elapsed = perf_counter()-started
        result["packs"].append(dict(order=indices,seconds=durations,wall_s=elapsed,
                                    answers=[fingerprint(rows) for rows in values]))
    key = "__role_search_update__"
    with snapshot() as old:
        if answers(old)!=expected:
            raise ValueError("Old snapshot was not pinned")
        for action,title in (("created","Tai nạn CRASH * ?"),("updated","Crash update"),("deleted",None)):
            row = [key,title,"probe",None]
            start = perf_counter()
            if action=="created":
                db.execute("INSERT INTO articles (article_key,title,source,published_at) VALUES (?,?,?,?)",row)
            elif action=="updated":
                db.execute("UPDATE articles SET title=? WHERE article_key=?",[title,key])
            else:
                db.execute("DELETE FROM articles WHERE article_key=?",[key])
            sync = server.update(row,delete=action=="deleted") if server is not None else dict(action=action)
            if sync["action"]!=action:
                raise ValueError("Unexpected index operation")
            with snapshot() as new:
                fresh = answers(new)
            elapsed = perf_counter()-start
            wanted = [fingerprint(rows) for rows in reference(db)]
            result["changes"].append(dict(action=action,sync=sync,visible_s=elapsed,expected=wanted,
                                          fresh=fresh,old=answers(old)))
    validate(result)
    return result


def trial(exp,remote,rep):
    import duckdb
    source = exp/"runs"/ORIGIN/"canonical.duckdb"
    before = digest(source)
    with tempfile.TemporaryDirectory(dir="/work") as tmp, ExitStack() as stack:
        path = Path(tmp)/"normalized.duckdb"
        setup = prepare(source,path)
        db,reader = [stack.enter_context(duckdb.connect(str(path))) for _ in range(2)]
        for handle in (db,reader):
            handle.execute("SET TimeZone='UTC'")
            handle.execute("SET threads="+("1" if remote else "2"))
        rows = logical_result(db.execute("SELECT article_key,title,source,published_at FROM articles "
                                         "ORDER BY published_at DESC NULLS LAST, article_key").fetchall())
        server = index = None
        if remote:
            server = Titles("w6-"+uuid4().hex)
            stack.callback(server.close)
            server.ready()
            index = server.build(rows)
            with server.snapshot() as pit:
                if server.search(pit)!=rows:
                    raise ValueError("Missing search documents")
        data = exercise(db,reader,server,rep)
        data.update(setup=setup,index=index,database_sha256=before,articles_sha256=fingerprint(rows))
        if digest(source)!=before:
            raise ValueError("Source fixture changed")
        return data


def run(exp,origin,role,rep):
    if origin!=ORIGIN or not 1<=rep<=5 or not __debug__:
        raise ValueError("Unexpected W3 trial")
    if role=="host":
        from query_service import host
        host(exp,origin,"elastic","elastic",SCOPE,COMPOSE,IMAGE,validate,
             script="benchmark/roles/search_series.py",extra=(str(rep),))
    elif role=="local":
        core = core_fingerprint()
        if core!=json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]:
            raise ValueError("Unexpected source")
        original = load_checked(exp/"runs"/origin,core)
        pointer = Path(__file__).resolve().parents[2]/"data_artifacts/dashboard_current.json"
        before = digest(pointer)
        target = exp/"search_checks"/("P5-search-"+uuid4().hex[:12])
        target.mkdir(parents=True)
        harness = freeze_harness(target)
        result = trial(exp,False,rep)
        if core_fingerprint()!=core or digest(pointer)!=before:
            raise ValueError("Production state changed")
        result.update(trial_id=target.name,origin_trial=origin,candidate="duckdb",status="passed",
                      queries_equal=True,scope=SCOPE,fixture_unchanged=True,production_pointer_unchanged=True,
                      business_source_unchanged=True,ranking_eligible=False,core_sha256=core,
                      dataset_sha256=original["dataset_sha256"],harness_sha256=harness)
        atomic_json(target/"search_validation.json",result)
    else:
        target = (exp/"elastic_checks"/role).resolve()
        if target.parent!=exp/"elastic_checks" or not role.startswith("P5-elastic-"):
            raise ValueError("Unexpected private target")
        atomic_json(target/"answers.json",trial(exp,True,rep))


if __name__=="__main__":
    run(current(sys.argv[1]).resolve(),sys.argv[2],sys.argv[3],int(sys.argv[4]))
