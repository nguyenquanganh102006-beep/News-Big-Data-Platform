"""Compile A2 transactions offline. No NLP, Kafka or oracle work in database timers."""
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory

from .model import diff, digest, empty, encode, validate

HERE = Path(__file__).resolve().parent
SIZES = {"smoke":100,"pilot":200,"S":300,"M":1200,"L":3228}


def read_state(repo):
    state = empty()
    def rows(table,skip):
        cur = repo.connection.execute(f"SELECT * EXCLUDE({skip}) FROM {table} ORDER BY 1")
        names = [col[0] for col in cur.description]
        return {r[0]:dict(zip(names,r)) for r in cur.fetchall()}
    state["events"] = rows("accident_events","created_at,updated_at")
    links = rows("event_articles","assigned_at")
    reviews = {r["article_key"]:r for r in rows("match_reviews","created_at").values()}
    for k,a in rows("articles","ingested_at").items():
        a.update(link=links.get(k),event=links.get(k,{}).get("event_id"),review=reviews.get(k))
        state["articles"][k] = a
    return json.loads(encode(state))


def capture(path,stream=False):
    from a2.gold import ProvisionalRepository,CanonicalRepository
    repo = (ProvisionalRepository if stream else CanonicalRepository)(path)
    try:
        return read_state(repo)
    finally:
        repo.close()


def probes(path,stream,rows):
    from a2.gold import ProvisionalRepository,CanonicalRepository,Members
    from config import MatchConfig
    from events.adapter import prepare_article
    repo = (ProvisionalRepository if stream else CanonicalRepository)(path)
    repo.past_only = True
    hours = 4 if stream else 72
    config = MatchConfig(radius_hours=hours,followup_radius_hours=hours)
    output = []
    try:
        members = Members(repo)
        for row in rows:
            a = prepare_article(row,row["article_key"])
            result = repo.find_candidates(a,config,members)
            signature = [(e["event_id"],e["anchor_article_key"],sorted(m["article_key"] for m in e["members"]),
                          e["vehicles"]) for e in result]
            output.append(dict(input=row,expected=signature))
    finally:
        repo.close()
    return output


def compile_tape(folder,frame):
    from a2.gold import apply_gold
    import polars as pl
    canonical,stream,overlay = [folder/(name+".duckdb") for name in ("canonical","stream","overlay")]
    settings = {"stream":stream}
    key = "article_key"
    rows = frame.to_dicts()
    source = {r[key]:r for r in rows}
    if len(source)!=len(rows):
        raise ValueError("unexpected multiple Silver revisions")
    def unchecked(part):
        return part.with_columns(pl.lit(False).alias("is_duplicate"),pl.lit("unchecked").alias("duplicate_status"))
    apply_gold(stream,unchecked(frame),4,settings,provisional=True)
    apply_gold(canonical,frame,72,settings,reconcile=True)
    full = capture(canonical)
    provisional = capture(stream,True)
    validate(full)
    validate(provisional)
    # Include members of an actual shared incident plus reviews and unrelated articles.
    multi = next((e for e in full["events"].values() if e["article_count"]>1),None)
    shared = [k for k,a in full["articles"].items() if multi and a["event"]==multi["event_id"]]
    # Guarantee an event change in the first batch, even if recent articles all require review.
    example = (multi or next(iter(full["events"].values())))["anchor_article_key"]
    chosen = list(dict.fromkeys([example,*shared]+[r[key] for r in rows[-16:]]))
    chosen.sort(key=lambda k:(source[k]["pub_date"],k))
    seed = folder/"seed.duckdb"
    apply_gold(seed,frame.filter(~pl.col(key).is_in(chosen)),72,settings,reconcile=True)
    base = previous = capture(seed)
    writes = []
    for k in chosen:
        apply_gold(seed,frame.filter(pl.col(key)==k),72,settings,reconcile=True)
        current = capture(seed)
        writes.append(diff(previous,current))
        previous = current
    # Existing production correction path, including replacement of an anchor.
    anchor = (multi or next(iter(full["events"].values())))["anchor_article_key"]
    one = frame.filter(pl.col(key)==anchor)
    revision = one.with_columns((pl.col("injuries").fill_null(0)+1).alias("injuries"))
    changes = []
    state = full
    for label,part in [("revision",revision),("reprocess",revision),
                       ("remove",one.with_columns(pl.lit(True).alias("is_duplicate"))),
                       ("late",one)]:
        if label=="late":
            from datetime import timedelta
            start = source[anchor]["pub_date"]
            part = frame.filter(pl.col("pub_date").is_between(start,start+timedelta(hours=72)))
        apply_gold(canonical,part,72,settings,reconcile=True,revisit=label=="late")
        current = capture(canonical)
        current["revisions"] = dict(state["revisions"])
        if label=="revision":
            before = state["articles"][anchor]["input_fingerprint"]
            after = current["articles"][anchor]["input_fingerprint"]
            if before==after:
                raise ValueError("revision fixture did not change fingerprint")
            current["revisions"][digest([anchor,before,after])] = dict(article=anchor,old=before,new=after)
        changes.append([label,diff(state,current),validate(current)])
        state = current
    shutil.copyfile(canonical,overlay)
    apply_gold(overlay,unchecked(revision),4,settings,overlay=True)
    projected = capture(overlay)
    projected["revisions"] = state["revisions"]
    changes += [["overlay",diff(state,projected),validate(projected)],
                ["reconcile",diff(projected,state),validate(state)]]
    from events.adapter import prepare_article
    eligible = [row for row in rows if not prepare_article(row,row[key])["reasons"]]
    # Hold out whole articles, retaining the actual anchor of each shared incident.
    anchors = {e["anchor_article_key"] for e in full["events"].values() if e["article_count"]>1}
    eligible = [r for r in eligible if r[key] not in anchors]
    held = list(dict.fromkeys([k for k in shared if k not in anchors]+
                              [r[key] for r in eligible[::max(1,len(eligible)//40)][:min(40,len(rows)//5)]]))
    sample = [source[k] for k in held]
    if not sample:
        raise ValueError("no eligible query articles")
    sample.append(dict(sample[0],pub_date=sample[0]["pub_date"].replace(year=2000,day=1)))
    train = frame.filter(~pl.col(key).is_in(held))
    queries, catalogs = {},{}
    for h in (4,72):
        path = folder/f"lookup{h}.duckdb"
        apply_gold(path,unchecked(train) if h==4 else train,h,settings,provisional=h==4,reconcile=h==72)
        catalogs[str(h)] = capture(path,h==4)
        validate(catalogs[str(h)])
        queries[str(h)] = probes(path,h==4,sample)
    return dict(full=full,stream=provisional,base=base,writes=writes,final=validate(previous),
                catalogs=catalogs,changes=changes,queries=queries,profile=dict(articles=len(rows),events=len(full["events"]),
                assignments=sum(bool(a["event"]) for a in full["articles"].values()),
                reviews=sum(bool(a["review"]) for a in full["articles"].values()),
                write_decisions=dict(Counter((v["link"] or {}).get("decision","review")
                      for step in writes for v in step["articles"].values() if v)),
                lookup_events={h:len(c["events"]) for h,c in catalogs.items()},
                revisions=1,synthetic_controls=["injury correction","removal","empty window"],
                candidate_counts={h:dict(Counter(len(q["expected"]) for q in qs)) for h,qs in queries.items()}))


def build(size):
    import polars as pl
    manifest = json.loads((HERE/"manifest.json").read_bytes())
    src = Path("/fixtures/silver.parquet")
    if sha256(src.read_bytes()).hexdigest()!=manifest["sha256"]:
        raise ValueError("unrecognized Silver snapshot")
    frame = pl.read_parquet(src).filter((pl.col("accident_label")=="accident") & ~pl.col("is_duplicate"))
    frame = frame.sort(["pub_date","article_key"])
    if len(frame)!=manifest["eligible_rows"]:
        raise ValueError("Silver eligibility drift")
    if size=="pilot":
        frame = frame.slice(SIZES["smoke"],SIZES["pilot"])
    else:
        frame = frame.head(SIZES[size]) if size=="smoke" else frame.tail(SIZES[size])
    from a2.processing import version
    from importlib.metadata import version as package
    dependencies = [package(name) for name in ("fastembed","duckdb","polars","onnxruntime","scikit-learn")]
    checksum = digest([version(),dependencies,manifest["sha256"],size,frame["article_key"].to_list(),sha256(Path(__file__).read_bytes()).hexdigest()])
    root = Path(os.environ["PHASE4_DB_DIR"])
    path = root/(checksum+".json")
    if not path.exists():
        with TemporaryDirectory(dir=root) as folder:
            data = compile_tape(Path(folder),frame)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(encode(data))
            tmp.replace(path)
    return path


def tape(size):
    # Never retain encoder, DuckDB oracle buffers or cached profiles in a measured client.
    import subprocess
    import sys
    result = subprocess.run([sys.executable,"-m","phase4.reference",size],
                            stdout=subprocess.PIPE,text=True,check=True)
    path = Path(result.stdout.strip().splitlines()[-1])
    import hashlib
    checksum = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda:stream.read(2**20),b""):
            checksum.update(block)
    with path.open(encoding="utf8") as stream:
        return json.load(stream),checksum.hexdigest()


if __name__=="__main__":
    import sys
    print(build(sys.argv[1]))
