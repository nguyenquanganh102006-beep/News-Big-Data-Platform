"""Build the same A2 historical tables on real mixed article slices."""
from datetime import timedelta
import json
from hashlib import sha256
from pathlib import Path
import time

from phase3.extension_plan import digest
from phase3.pipeline import ROOT, normalized, enrich, cd, gold, pl, _gold

DATA = ROOT/"extended.json"


def checksum(path):
    with path.open("rb") as f:
        h = sha256()
        for block in iter(lambda:f.read(1048576),b""):
            h.update(block)
    return h.hexdigest()


def build(name, rows, first, corpus_hash):
    start = time.monotonic()
    path = ROOT/f"history{name}.duckdb"
    meta = path.with_suffix(".meta")
    if path.exists() and meta.exists():
        info = json.loads(meta.read_bytes())
        if info["corpus_hash"]!=corpus_hash or info["file_hash"]!=checksum(path):
            raise ValueError(f"Unexpected snapshot {name}")
        return info
    if path.exists():
        raise FileExistsError(path)
    raw = [normalized(r["article"]) for r in rows]
    if any(r["article_key"]!=item["article_key"] for r,item in zip(raw,rows)):
        raise ValueError("Article key discrepancy")
    raw.sort(key=lambda r:(cd._utc(r["pub_date"]),r["article_key"]))
    stamp = cd._utc(normalized(first["article"])["pub_date"])
    if len(set(r["article_key"] for r in raw))!=len(raw) or cd._utc(raw[-1]["pub_date"])>stamp:
        raise ValueError("Repeated or non-causal historical key")
    print("building",name,len(raw),flush=True)
    frame = enrich(cd.detect_duplicate_articles(pl.DataFrame(raw)))
    tmp = path.with_suffix(f".building-{time.time_ns()}")
    gold.apply_gold(tmp,frame,72,{},reconcile=True)
    with gold.duckdb.connect(str(tmp)) as db:
        db.execute("CREATE TABLE receipts(id VARCHAR PRIMARY KEY, payload VARCHAR, path VARCHAR, checksum VARCHAR)")
        db.register("history_rows",pl.DataFrame({"payload":[json.dumps(r) for r in raw]}).to_arrow())
        db.execute("CREATE TABLE context AS SELECT payload FROM history_rows")
        counts, checks, hashes, _ = _gold(db)
        if not all(checks.values()):
            raise ValueError(checks)
        active_events = db.execute("""SELECT count(*) FROM canonical_events
            WHERE anchor_published_at BETWEEN ? AND ?""",[stamp-timedelta(hours=4),stamp]).fetchone()[0]
        active_articles = db.execute("""SELECT count(*) FROM canonical_articles
            WHERE published_at BETWEEN ? AND ?""",[stamp-timedelta(hours=4),stamp]).fetchone()[0]
    info = dict(corpus_hash=corpus_hash, file_hash=checksum(tmp),logical_hash=digest([raw,hashes]),
                bytes=tmp.stat().st_size,seconds=time.monotonic()-start,history=len(raw),
                counts=counts,active_l2=active_events,active_articles=active_articles,
                active_l1=sum(stamp-timedelta(hours=24)<=cd._utc(r["pub_date"])<=stamp for r in raw),
                filtered_accidents=frame.filter(pl.col("accident_label")=="accident").height,
                duplicates=frame["is_duplicate"].sum(),first_input=stamp.isoformat())
    tmp.rename(path)
    meta.write_text(json.dumps(info))
    print(name,info,flush=True)
    return info


def main():
    corpus = json.loads(DATA.read_bytes())
    h = checksum(DATA)
    if len(corpus["history"])!=20000 or len(corpus["load"])!=1200:
        raise ValueError("unexpected dataset size")
    for k in ("stream","load","diagnostic"):
        first = min(corpus[k],key=lambda r:cd._utc(r["published_at"]))
        past = corpus["diagnostic_history"] if k=="diagnostic" else corpus["history"]
        if set(r["article_key"] for r in past).intersection(r["article_key"] for r in corpus[k]):
            raise ValueError(f"overlap with history {k}")
        if max(cd._utc(r["published_at"]) for r in past)>cd._utc(first["published_at"]):
            raise ValueError(f"future history for {k}")
    for n in (5000,20000):
        build(str(n),corpus["history"][-n:],corpus["stream"][0],h)
    build("diag",corpus["diagnostic_history"],corpus["diagnostic"][0],h)


if __name__=="__main__":
    main()
