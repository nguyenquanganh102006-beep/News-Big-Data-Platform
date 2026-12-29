"""Independent single-arrival A2 reference. Only structural digests leave /work."""
import json
import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import duckdb
import polars as pl
from .history import record,runtime,process
from .plans import HERE


def digest(value):
    return hashlib.sha256(json.dumps(value,default=str,sort_keys=True).encode()).hexdigest()


def audit(path,frame=None):
    if frame is None:
        frame = pl.concat([pl.read_parquet(p) for p in (path/"silver/stream").glob("*.parquet")],how="diagonal_relaxed")
    rows = frame.sort("article_key").to_dicts() if frame.height else []
    with duckdb.connect(str(path/"state.duckdb"),read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        raw = db.execute("""SELECT article_key,fingerprint,label,stream_dirty FROM raw_articles
            JOIN processing_state USING(article_key) ORDER BY 1""").fetchall()
        status = db.execute("SELECT article_key,status FROM kafka_messages WHERE topic!='history' ORDER BY 1,2").fetchall()
    with duckdb.connect(str(path/"stream.duckdb"),read_only=True) as db:
        db.execute("SET TimeZone='UTC'")
        articles = db.execute("SELECT article_key,input_fingerprint FROM provisional_articles ORDER BY 1").fetchall()
        links = db.execute("SELECT article_key,event_id,decision FROM provisional_event_articles ORDER BY 1").fetchall()
        reviews = db.execute("SELECT article_key,reasons,status FROM provisional_match_reviews ORDER BY 1").fetchall()
        events = db.execute("SELECT * EXCLUDE(created_at,updated_at) FROM provisional_events ORDER BY 1").fetchall()
    checks = dict(unchecked=all(r["is_duplicate"] is False and r["duplicate_status"]=="unchecked" for r in rows),
                  versions=all(not r[3] for r in raw) and {r[0] for r in status}=={r["article_key"] for r in rows},
                  assignment=sorted(r[0] for r in links+reviews)==[r[0] for r in articles],
                  accident_keys=[r[0] for r in raw if r[2]=="accident"]==[r[0] for r in articles],
                  no_quarantine=all(r[1]!="quarantined" for r in status))
    return dict(checks=checks,silver=digest(rows),versions=digest(raw),statuses=digest(status),
                gold=digest(articles),membership=digest(links),reviews=digest(reviews),aggregates=digest(events),
                event_count=len(events),review_count=len(reviews),link_count=len(links),messages=len(status))


def main():
    rows = json.loads(Path("/work/a2edges.json").read_bytes())
    with TemporaryDirectory(dir="/work") as name:
        path = Path(name)
        rt = runtime(path)
        for i,row in enumerate(rows):
            item = record(row,i)
            rt.state.ingest([item])
            assert rt.state.ingest([item])["replayed"]==1
            process(rt)
        statuses = [v for v, in rt.state.db.execute("SELECT status FROM kafka_messages ORDER BY offset_id").fetchall()]
        assert statuses[-3:]==["unchanged","updated","stale_snapshot"],statuses
        rt.state.close()
        result = audit(path)
        print(result)
        assert all(result["checks"].values()) and result["review_count"] and result["link_count"]>result["event_count"]
        target = HERE/"reports/oracle.json"
        target.parent.mkdir(exist_ok=True)
        target.write_text(json.dumps(dict(audit=result,statuses=statuses,dataset_hash=digest(rows)),indent=2)+"\n")


if __name__=="__main__":
    main()
