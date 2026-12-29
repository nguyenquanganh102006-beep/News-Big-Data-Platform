"""Prepare disposable operational A2 snapshots without any online copy search."""
import json
import re
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from a2.state import State
from a2.processing import version,review_annotations
from a2.windows import silver_rows,checkpoint
from a2.gold import apply_gold,ProvisionalRepository,DDL

ROOT = Path("/work/a2ref")


def record(item,offset,topic="a2-edge",partition=0):
    return SimpleNamespace(topic=topic,partition=partition,offset=offset,
        value=json.dumps(dict(article=item["article"],bronze_reference=item["id"])).encode())


def runtime(path):
    path.mkdir(parents=True,exist_ok=True)
    repo = ProvisionalRepository(path/"stream.duckdb")
    repo.connection.execute(re.sub(r" REFERENCES \w+\(\w+\)", "", DDL))
    repo.close()
    return SimpleNamespace(state=State(path/"state.duckdb"),settings=dict(silver=path/"silver",stream=path/"stream.duckdb"),
                           annotations=review_annotations(),enrich=False,version=version())


def process(rt):
    db = rt.state.db
    for day, in db.execute("SELECT DISTINCT date_trunc('day',published_at) FROM processing_state WHERE stream_dirty ORDER BY 1").fetchall():
        frame = silver_rows(rt,day,day+timedelta(days=1),"stream")
        apply_gold(rt.settings["stream"],frame,4,{},provisional=True)
        checkpoint(db,"stream",frame)


def main():
    data = json.loads(Path("/work/extended.json").read_bytes())
    diagnostic = (0,6,7,18,17,369,377,378,393,394,395,396,397,399,363,6)
    edges = [dict(data["diagnostic"][j],_partition=i) for i,j in enumerate(diagnostic)]
    item = edges[0]
    updated = dict(item,article=dict(item["article"],crawled_at="2030-01-01T00:00:00Z",
                   description=(item["article"].get("description") or "")+" Updated report."))
    stale = dict(item,article=dict(item["article"],crawled_at="2020-01-01T00:00:00Z"))
    edges.extend([item,updated,stale])
    Path("/work/a2edges.json").write_text(json.dumps(edges))
    for n in (0,50,400,800,5000,20000):
        path = ROOT/str(n)
        if (path/"stats.json").exists():
            continue
        rt = runtime(path)
        rows = sorted(data["history"][-n:],key=lambda r:r["published_at"]) if n else []
        for i in range(0,n,500):
            print(n,i,rt.state.ingest([record(x,j,"history") for j,x in enumerate(rows[i:i+500],i)]),flush=True)
        process(rt)
        stats = rt.state.counts()
        rt.state.close()
        repo = ProvisionalRepository(path/"stream.duckdb")
        stats["events"] = repo.connection.execute("SELECT count(*) FROM accident_events").fetchone()[0]
        repo.close()
        assert stats["articles"]==n and not stats["quarantined"]
        (path/"stats.json").write_text(json.dumps(stats))
        print(n,stats,flush=True)


if __name__=="__main__":
    main()
