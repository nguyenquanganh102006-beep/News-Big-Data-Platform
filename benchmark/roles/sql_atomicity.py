"""W5 crash boundaries on the same normalized dashboard SQL tables as W6."""
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from time import perf_counter
from uuid import uuid4

from experiment import current,digest,core_fingerprint,freeze_harness
from a2.config import atomic_json
from query_pack import logical_result,prepare,results

ORIGIN = "P1-bulk-polars-182129-908b15"
EVENT = "role_w5_private_event"
FAILURES = ("event","link","summary","committed")
SUMMARY = """SELECT count(*) AS n_events, sum(total_fatalities) AS fatalities,
    sum(total_injuries) AS injuries, (SELECT count(*) FROM event_articles) AS n_links,
    (SELECT count(*) FROM match_reviews WHERE status='pending') AS n_reviews FROM events"""


def connect(root, backend):
    if backend=="postgresql":
        from query_postgres import Backend
        return Backend("role_w6_"+root.name).connect()
    if backend!="duckdb":
        raise ValueError("Unexpected SQL backend")
    import duckdb
    db = duckdb.connect(str(root/"fixture.duckdb"))
    db.execute("SET TimeZone='UTC'")
    db.execute("SET threads=2")
    return db


def setup(db):
    db.execute("BEGIN")
    db.execute("CREATE INDEX role_link_lookup ON event_articles(event_id,article_key)")
    db.execute("CREATE INDEX role_review_lookup ON match_reviews(article_key,status)")
    db.execute("CREATE TABLE role_summary AS "+SUMMARY)
    db.execute("CREATE TABLE role_applied(operation VARCHAR PRIMARY KEY,revision BIGINT UNIQUE)")
    key = db.execute("""SELECT r.article_key FROM match_reviews r JOIN articles a USING(article_key)
        WHERE r.status='pending' AND NOT EXISTS (SELECT 1 FROM event_articles l
        WHERE r.article_key=l.article_key) ORDER BY r.article_key LIMIT 1""").fetchone()
    if not key or db.execute("SELECT count(*) FROM events WHERE event_id=?",[EVENT]).fetchone()[0]:
        raise ValueError("Missing pending review or occupied test event")
    db.execute("COMMIT")
    return key[0]


def snapshot(db,key):
    revision = db.execute("SELECT value FROM generation").fetchone()[0]
    summary = logical_result(db.execute("SELECT * FROM role_summary").fetchall())
    if summary!=logical_result(db.execute(SUMMARY).fetchall()):
        raise ValueError("Materialized totals differ from current events")
    events = db.execute("SELECT total_fatalities,total_injuries FROM events WHERE event_id=?",[EVENT]).fetchall()
    links = db.execute("SELECT event_id FROM event_articles WHERE article_key=?",[key]).fetchall()
    reviews = db.execute("SELECT status FROM match_reviews WHERE article_key=?",[key]).fetchall()
    ops = db.execute("SELECT operation,revision FROM role_applied ORDER BY revision").fetchall()
    if revision not in range(4) or ops!=list(zip(("resolve","correct","retract"),range(1,revision+1))):
        raise ValueError("Incomplete operation history")
    if revision in (0,3):
        if events or links or reviews!=[("pending",)]:
            raise ValueError("Broken pending state")
    elif events!=[(revision,None)] or links!=[(EVENT,)] or reviews:
        raise ValueError("Broken resolved state")
    answers = results(db)
    # Include the complete fact tables so changes invisible to aggregates cannot pass.
    facts = {table:logical_result(db.execute("SELECT * FROM "+table+" ORDER BY 1").fetchall())
             for table in ("events","articles","event_articles","match_reviews")}
    checksum = sha256(json.dumps([facts,answers],sort_keys=True,ensure_ascii=False).encode()).hexdigest()
    return dict(revision=revision,summary=summary,content_sha256=checksum)


def apply(db,key,operation,boundary=None):
    revision = ("resolve","correct","retract").index(operation)+1
    db.execute("BEGIN")
    if db.execute("SELECT revision FROM role_applied WHERE operation=?",[operation]).fetchone():
        db.execute("ROLLBACK")
        return False
    if db.execute("SELECT value FROM generation").fetchone()[0]!=revision-1:
        db.execute("ROLLBACK")
        raise ValueError("Operation out of sequence")
    if operation=="resolve":
        db.execute("""INSERT INTO events(event_id,first_published_at,total_fatalities,total_injuries,
            recorded_day,recorded_month) VALUES (?,TIMESTAMPTZ '2026-11-17 10:00:00+00',1,NULL,
            DATE '2026-11-17',DATE '2026-11-01')""",[EVENT])
    elif operation=="correct":
        db.execute("UPDATE events SET total_fatalities=2 WHERE event_id=?",[EVENT])
    else:
        db.execute("DELETE FROM events WHERE event_id=?",[EVENT])
    if boundary:
        boundary("event")
    if operation=="resolve":
        db.execute("DELETE FROM match_reviews WHERE article_key=?",[key])
        db.execute("INSERT INTO event_articles VALUES (?,?)",[key,EVENT])
    elif operation=="retract":
        db.execute("DELETE FROM event_articles WHERE article_key=?",[key])
        db.execute("INSERT INTO match_reviews VALUES (?,'pending')",[key])
    if boundary:
        boundary("link")
    db.execute("DELETE FROM role_summary")
    db.execute("INSERT INTO role_summary "+SUMMARY)
    db.execute("UPDATE generation SET value=?",[revision])
    db.execute("INSERT INTO role_applied VALUES (?,?)",[operation,revision])
    if boundary:
        boundary("summary")
    db.execute("COMMIT")
    if boundary:
        boundary("committed")
    return True


def crash(root,backend,phase,nonce):
    key = json.loads((root/"key.json").read_bytes())
    def fail(stage):
        if stage==phase:
            concurrent = None
            if phase!="committed":
                with connect(root,backend) as reader:
                    concurrent = snapshot(reader,key)
            atomic_json(root/(phase+".json"),dict(stage=stage,pid=os.getpid(),ppid=os.getppid(),backend=backend,
                                                 nonce=nonce,concurrent=concurrent))
            os._exit(75)
    with connect(root,backend) as db:
        apply(db,key,"resolve",fail)
    raise RuntimeError("Missed crash point")


def exercise(root,backend):
    with connect(root,backend) as db:
        key = setup(db)
        baseline = snapshot(db,key)
    atomic_json(root/"key.json",key)
    phases = {}
    for phase in FAILURES:
        nonce = uuid4().hex
        child = subprocess.Popen([sys.executable,str(Path(__file__).resolve()),"--crash",str(root),backend,phase,nonce])
        try:
            code = child.wait(timeout=120)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise
        marker = json.loads((root/(phase+".json")).read_bytes())
        # A Windows virtualenv may put a Python launcher between the two processes.
        related = marker["pid"]==child.pid or (os.name=="nt" and marker["ppid"]==child.pid)
        if code!=75 or not related or (marker["stage"],marker["backend"],marker["nonce"])!=(phase,backend,nonce):
            raise ValueError(f"Unverified writer crash: {phase}, launcher={child.pid}, code={code}, {marker}")
        start = perf_counter()
        with connect(root,backend) as reader:
            actual = snapshot(reader,key)
        if phase=="committed":
            if actual["revision"]!=1:
                raise ValueError("Lost acknowledged commit")
        elif actual!=baseline or marker["concurrent"]!=baseline:
            raise ValueError("Partial transaction visible after writer death")
        phases[phase] = dict(observed=actual,open_and_check_s=perf_counter()-start,exit_code=code,marker=marker)
    with connect(root,backend) as writer, connect(root,backend) as reader:
        if apply(writer,key,"resolve") or snapshot(reader,key)!=actual:
            raise ValueError("Lost-response retry changed data")
        for op in ("correct","retract"):
            reader.execute("BEGIN")
            before = snapshot(reader,key)
            if before!=actual:
                raise ValueError("Reader did not observe previous commit")
            start = perf_counter()
            if not apply(writer,key,op):
                raise ValueError("Unexpected duplicate operation")
            elapsed = perf_counter()-start
            if snapshot(reader,key)!=before:
                raise ValueError("Repeatable reader observed mixed versions")
            reader.execute("COMMIT")
            actual = snapshot(reader,key)
            if actual["revision"]!=before["revision"]+1 or apply(writer,key,op):
                raise ValueError("Non-idempotent update")
            phases[op] = dict(observed=actual,write_s=elapsed)
    with connect(root,backend) as reader:
        if snapshot(reader,key)!=dict(baseline,revision=3):
            raise ValueError("Retraction did not restore original dashboard facts")
    return dict(baseline=baseline,phases=phases,key=key)


def worker(exp,token,backend):
    from checked_trial import load_checked
    if backend not in ("duckdb","postgresql") or len(token)!=32 or any(c not in "0123456789abcdef" for c in token):
        raise ValueError("Invalid isolated fixture")
    target = exp/"sql_crash_checks"/token
    (target/backend).mkdir()
    root = Path("/work")/backend/token
    root.mkdir(parents=True)
    core = core_fingerprint()
    home = exp/"runs"/ORIGIN
    load_checked(home,core)
    db = home/"canonical.duckdb"
    before = digest(db)
    fixture = root/"fixture.duckdb"
    report = dict(backend=backend,source_database_sha256=before,core_sha256=core,
                  preparation=prepare(db,fixture),harness=freeze_harness(target/backend))
    if backend=="postgresql":
        from query_postgres import Backend
        report["import"] = Backend("role_w6_"+token).setup(fixture)
    report.update(exercise(root,backend))
    if digest(db)!=before:
        raise ValueError("Original database changed")
    atomic_json(target/(backend+".json"),report)


if __name__=="__main__":
    if sys.argv[1]=="--crash":
        crash(Path(sys.argv[2]),sys.argv[3],sys.argv[4],sys.argv[5])
    else:
        worker(current(sys.argv[1]).resolve(),sys.argv[2],sys.argv[3])
