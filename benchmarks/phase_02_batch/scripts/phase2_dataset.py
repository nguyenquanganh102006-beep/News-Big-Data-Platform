"""Inventory all Bronze and lock two additional contiguous A2 Batch workloads."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from scripts.phase02_dataset import ROOT, DATA, REFERENCE, checksum, encode, identify, stats, windows
from config.article_sources import ARTICLE_LANGUAGES
from preprocessors.rss_generic import parse_rss_date
from preprocessors.utils import dedup_normalize_article_url

CACHE = ROOT / "data_artifacts/p2dataset"
OLD = ROOT / "data_artifacts/phase01_analysis"
DOC = ROOT / "docs/benchmark/phase_2/extended"
VN = timezone(timedelta(hours=7))
ORDER = ("published_at", "captured_at", "id")
NAMES = ("high", "extreme")
FIELDS = "fileid src lang u title descr body tl dl bl pub cap".split()
SCHEMA = pa.schema([(n, pa.string()) for n in FIELDS[:7]]
                   + [(n, pa.int32()) for n in FIELDS[7:10]]
                   + [(n, pa.timestamp("us")) for n in FIELDS[10:]])


def write(path, result):
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True, default=str)
                    + "\n", encoding="utf8", newline="\n")


def walk(path):
    for entry in os.scandir(path):
        if entry.is_dir():
            yield from walk(entry.path)
        elif entry.name.endswith(".parquet"):
            yield entry


def cut(as_of=None):
    CACHE.mkdir(parents=True, exist_ok=True)
    now = datetime.fromisoformat(as_of).astimezone(VN) if as_of else datetime.now(VN)
    paths = {Path(e.path).relative_to(ROOT).as_posix(): [e.stat().st_size, e.stat().st_mtime]
             for e in walk(ROOT/"data/bronze") if e.stat().st_mtime <= now.timestamp()}
    write(CACHE/"cut.json", [now.isoformat(), paths])


def local(value):
    date = parse_rss_date(value)
    return date.astimezone(VN).replace(tzinfo=None) if date else None


def digest(s):
    return sha256(s.encode()).hexdigest() if s else None


def load(name):
    return name, (ROOT/name).read_bytes()


def chunks(names):
    with ThreadPoolExecutor(2) as pool:
        for i in range(0, len(names), 100):
            yield from pool.map(load, names[i:i+100])


def index(reuse):
    stamp, paths = json.loads((CACHE/"cut.json").read_bytes())
    existing = {}
    if reuse:
        existing = {f: [n, t] for f, n, t in json.loads((OLD/"cut.json").read_bytes())[1]
                    if f.startswith("data/bronze/") and f.endswith(".parquet")}
        if any(paths.get(f) != stat for f, stat in existing.items()):
            raise ValueError("incompatible Phase 0.1 cache, run without --reuse")
    buf = []
    names = sorted(f for f in paths if f not in existing and not f.endswith("/discovered.parquet"))
    print(stamp, len(paths), "parquet", len(names), "to index", flush=True)
    with pq.ParquetWriter(CACHE/"index.parquet", SCHEMA, compression="zstd") as out:
        def flush():
            out.write_table(pa.Table.from_arrays(list(zip(*buf)), schema=SCHEMA))
            buf.clear()
        if reuse:
            with pq.ParquetFile(OLD/"facts.parquet") as p:
                for b in p.iter_batches(columns=FIELDS, use_threads=False):
                    out.write_table(pa.Table.from_batches([b]).select(FIELDS))
        for i, (f, data) in enumerate(chunks(names)):
            a = f.split("/")
            with pq.ParquetFile(pa.BufferReader(data)) as p:
                for b in p.iter_batches(batch_size=1024, use_threads=False):
                    for row in b.to_pylist():
                        src = row.get("source") or row.get("source_domain") or a[2]
                        lang = row.get("language") or ARTICLE_LANGUAGES.get(src) or ("en" if a[2]=="english" else "vi")
                        u = dedup_normalize_article_url(row.get("link") or row.get("url"))
                        pub = local(row.get("pub_date") or row.get("published_at"))
                        cap = local(row.get("crawled_at") or row.get("collected_at") or row.get("system_created_at"))
                        vals = [(row.get(k) or "").strip() for k in ("title", "description", "content")]
                        buf.append((f, src, lang, digest(u), *map(digest, vals), *map(len, vals), pub, cap))
                        if len(buf) >= 20000:
                            flush()
            if not i % 1000:
                print(i, flush=True)
        if buf:
            flush()


def db_open():
    db = duckdb.connect()
    db.execute("SET threads=1; SET memory_limit='650MB'; SET preserve_insertion_order=false; SET enable_progress_bar=false")
    db.execute("SET temp_directory='" + (CACHE/"temp").as_posix() + "'")
    db.read_parquet(str(CACHE/"index.parquet")).create_view("raw")
    return db


def select(with_profile=False):
    db = db_open()
    stamp, paths = json.loads((CACHE/"cut.json").read_bytes())
    cutoff = datetime.fromisoformat(stamp).replace(tzinfo=None)
    db.execute("""CREATE TABLE uniq AS SELECT * FROM raw WHERE tl>0 AND u IS NOT NULL
      QUALIFY row_number() OVER (PARTITION BY u ORDER BY pub IS NOT NULL DESC,
      cap DESC NULLS LAST,bl DESC,fileid,title,src,descr,body,pub)=1""")
    db.execute("""CREATE TABLE rolling AS
      WITH hourly AS (SELECT time_bucket(interval '15 minutes',pub) ts,count(*) n
          FROM uniq WHERE year(pub)=2026 AND pub<=? GROUP BY 1),
      grid AS (SELECT ts, coalesce(n,0) n FROM generate_series(timestamp '2026-01-01',?,
          interval '15 minutes') z(ts) LEFT JOIN hourly USING(ts))
      SELECT ts + interval '15 minutes' edge,
          sum(n) OVER (ORDER BY ts ROWS BETWEEN 287 PRECEDING AND CURRENT ROW)::BIGINT urls,
          sum(n) OVER (ORDER BY ts ROWS BETWEEN 95 PRECEDING AND CURRENT ROW)::BIGINT new_urls
      FROM grid QUALIFY edge BETWEEN timestamp '2026-01-04' AND ?""", [cutoff]*3)
    info = {}
    for name, p in zip(NAMES, (0.95, 0.99)):
        target = db.execute("SELECT quantile_cont(urls, ?) FROM rolling", [p]).fetchone()[0]
        end, urls, delta = db.execute("""SELECT * FROM rolling WHERE edge >= timestamp '2026-01-05'
            ORDER BY abs(urls-?),edge LIMIT 1""", [target]).fetchone()
        print(name, target, end, urls, delta, flush=True)
        dates = [end-timedelta(hours=h) for h in (96, 24, 0)]
        files = [f for f, in db.execute("""SELECT DISTINCT fileid FROM raw
            WHERE pub>=? AND pub<? ORDER BY 1""", [dates[0], end]).fetchall()]
        print(len(files), "files", flush=True)
        info[name] = dict(zip(("history_start","start","end"),
                              [t.replace(tzinfo=VN).isoformat() for t in dates]),
                          percentile=p, target=target, urls72=urls, urls24=delta, files=files)
    if (DOC/"manifest.json").exists():
        frozen = json.loads((DOC/"manifest.json").read_bytes())
        if frozen["inventory_at"] != stamp or any(
            info[k]["end"] != frozen["workloads"][k]["end"] for k in NAMES
        ):
            raise ValueError("different inventory, keep the locked Phase 2 reference")
    write(CACHE/"choices.json", info)
    if with_profile:
        profile(db,stamp,paths)
    db.close()



def selected(choice, discarded):
    lo = datetime.fromisoformat(choice["history_start"])
    hi = datetime.fromisoformat(choice["end"])
    for i, (name, data) in enumerate(chunks(choice["files"])):
        filename = name.removeprefix("data/bronze/")
        if filename == name or ".." in Path(filename).parts:
            raise ValueError(name)
        if i % 500 == 0:
            print(i, flush=True)
        with pq.ParquetFile(pa.BufferReader(data)) as p:
            idx = -1
            for b in p.iter_batches(batch_size=512, use_threads=False):
                for row in b.to_pylist():
                    idx += 1
                    pub = parse_rss_date(row.get("pub_date") or row.get("published_at"))
                    if pub is None or not lo <= pub < hi:
                        continue
                    if name.endswith("/bodies.parquet") and not row.get("content"):
                        discarded["empty_body_snapshot"] += 1
                        continue
                    src = Path(filename).parent.name
                    if filename.startswith(("history_", "english/")):
                        src = row.get("source") or row.get("source_domain") or src
                    row.update(source=src, link=row.get("link") or row.get("url"),
                               pub_date=row.get("pub_date") or row.get("published_at"))
                    row = json.loads(json.dumps(row, default=lambda x: x.isoformat(), allow_nan=False))
                    if src not in ARTICLE_LANGUAGES:
                        discarded["unconfigured_source"] += 1
                        continue
                    if not (row.get("title") or "").strip():
                        discarded["missing_title"] += 1
                        continue
                    if not dedup_normalize_article_url(row.get("link")):
                        discarded["invalid_url"] += 1
                        continue
                    yield identify(dict(id=f"{filename}:{idx}", article=row))


def describe(rows, end):
    boundary = (datetime.fromisoformat(end)-timedelta(hours=72)).astimezone(timezone.utc).isoformat(timespec="microseconds")
    contextual = [r for r in rows if r["published_at"] >= boundary]
    return dict(rows=len(rows), urls=len({r["url_id"] for r in rows}),
                article_keys=len({r["article_key"] for r in rows}),
                rows72=len(contextual), observed_urls72=len({r["url_id"] for r in contextual}),
                observed_keys72=len({r["article_key"] for r in contextual}))


def build():
    DATA.mkdir(parents=True, exist_ok=True)
    DOC.mkdir(parents=True, exist_ok=True)
    ref = DOC/"manifest.json"
    frozen = json.loads(ref.read_bytes()) if ref.exists() else None
    selected_ranges = json.loads((CACHE/"choices.json").read_bytes()) if not frozen else frozen["workloads"]
    stamp = json.loads((CACHE/"cut.json").read_bytes())[0] if not frozen else frozen["inventory_at"]
    manifest = dict(schema=1, inventory_at=stamp, order=ORDER, workloads={}, splits={})
    old = windows(json.loads((REFERENCE/"config.json").read_bytes()))
    old_manifest = json.loads((REFERENCE/"manifest.json").read_bytes())
    for name in ("normal", "stress"):
        history = "history" if name == "normal" else "stress_history"
        rows = []
        for part in (history, name):
            path = DATA/(part+".jsonl")
            expected = old_manifest["splits"][part]
            if checksum(path) != expected["sha256"]:
                raise ValueError(part)
            with path.open(encoding="utf8") as f:
                rows.extend(json.loads(s) for s in f)
            manifest["splits"][part] = expected
        end = old[name][1].isoformat()
        manifest["workloads"][name] = dict(history_start=old[history][0].isoformat(), start=old[name][0].isoformat(),
                                            end=end, **describe(rows, end))
    del rows
    for name in NAMES:
        print(name, flush=True)
        choice = selected_ranges[name].copy()
        if frozen:
            choice["files"] = (DOC/(name+".txt")).read_text(encoding="utf8").splitlines()
        discarded = Counter()
        rows = sorted(selected(choice, discarded), key=lambda r: tuple(r[k] for k in ORDER))
        description = describe(rows, choice["end"])
        print(name, description, discarded, flush=True)
        if description["observed_keys72"] < manifest["workloads"]["normal"]["observed_keys72"] * 1.5:
            raise ValueError("insufficient increase in dedup inputs")
        start = datetime.fromisoformat(choice["start"]).astimezone(timezone.utc).isoformat(timespec="microseconds")
        sources = ("\n".join(choice.pop("files"))+"\n").encode()
        if not frozen:
            (DOC/(name+".txt")).write_bytes(sources)
        choice.update(description, discarded=discarded, sources_sha256=sha256(sources).hexdigest())
        manifest["workloads"][name] = choice
        for part in (name+"_history", name):
            group = [r for r in rows if (r["published_at"] >= start) == (part == name)]
            output = DATA/(part+".jsonl")
            tmp = DATA/(part+".tmp")
            with tmp.open("wb") as out:
                out.writelines(map(encode, group))
            sha = checksum(tmp)
            if frozen and frozen["splits"][part]["sha256"] != sha:
                raise ValueError("payload mismatch " + part)
            if output.exists():
                if checksum(output) != sha:
                    raise FileExistsError(output)
                tmp.unlink()
            else:
                tmp.rename(output)
            manifest["splits"][part] = dict(stats(group), sha256=sha)
            print(part, len(group), flush=True)
        del rows, group
    if frozen and frozen != json.loads(encode(manifest)):
        raise ValueError("manifest mismatch")
    if not frozen:
        write(ref, manifest)
    print("manifest verified", flush=True)


def verify():
    manifest = json.loads((DOC/"manifest.json").read_bytes())
    for name in NAMES:
        paths = (DOC/(name+".txt")).read_text(encoding="utf8").splitlines()
        if sha256(("\n".join(paths)+"\n").encode()).hexdigest() != manifest["workloads"][name]["sources_sha256"]:
            raise ValueError("source list mismatch " + name)
    for part, info in manifest["splits"].items():
        if checksum(DATA/(part+".jsonl")) != info["sha256"]:
            raise ValueError("input mismatch " + part)
        print(part, info["rows"], info["sha256"])


def export(db, name, query):
    dest = (DOC/(name+".csv")).as_posix()
    db.execute(f"COPY ({query}) TO '{dest}' (FORMAT CSV, HEADER true)")


def distribution(db, column, table):
    values = db.execute(f"""SELECT count(*),quantile_cont({column},[.5,.75,.95,.99]),max({column})
                            FROM {table}""").fetchone()
    return dict(zip(("n","p50","p75","p95","p99","max"), (values[0], *values[1], values[2])))


def profile(db, stamp, paths):
    DOC.mkdir(parents=True, exist_ok=True)
    db.execute(f"""COPY (SELECT u,lang,title FROM uniq)
                TO '{(CACHE/"uniq.parquet").as_posix()}' (FORMAT parquet)""")
    cutoff = datetime.fromisoformat(stamp).replace(tzinfo=None)
    db.execute("""CREATE TABLE daily AS
        SELECT ts::DATE published_day,coalesce(n,0) urls,coalesce(vi,0) vi,coalesce(en,0) en
        FROM generate_series(timestamp '2026-01-01', ?, interval '1 day') z(ts)
        LEFT JOIN (SELECT pub::date ts,count(*) n,count(*) FILTER(WHERE lang='vi') vi,
            count(*) FILTER(WHERE lang='en') en FROM uniq WHERE pub<=? GROUP BY 1)
        USING(ts)""", [cutoff, cutoff])
    export(db,"published_day","SELECT * FROM daily ORDER BY 1")
    export(db,"rolling72","SELECT * FROM rolling ORDER BY 1")
    export(db,"sources","""SELECT src,lang,count(*) urls,count(pub) with_date,
        count(*) FILTER(WHERE bl>0) with_body FROM uniq GROUP BY 1,2 ORDER BY 3 DESC,1,2""")
    def scalar(q):
        return db.execute(q).fetchone()[0]
    summary = dict(cut=stamp, parquet=len(paths), discovery_files=sum(f.endswith("/discovered.parquet") for f in paths),
                   files_sha256=sha256(encode(sorted(paths.items()))).hexdigest(),
                   observations=scalar("SELECT count(*) FROM raw"),
                   valid=scalar("SELECT count(*) FROM raw WHERE u IS NOT NULL AND tl>0"),
                   urls=scalar("SELECT count(*) FROM uniq"),
                   undated=scalar("SELECT count(*) FROM uniq WHERE pub IS NULL"),
                   languages=dict(db.execute("SELECT lang,count(*) FROM uniq GROUP BY 1").fetchall()),
                   sources=scalar("SELECT count(DISTINCT src) FROM uniq"),
                   exact_body_excess=scalar("SELECT count(body)-count(DISTINCT body) FROM uniq"),
                   exact_content_excess=scalar("""SELECT coalesce(sum(n-1),0)::BIGINT FROM
                     (SELECT count(*) n FROM uniq WHERE body IS NOT NULL OR descr IS NOT NULL
                     GROUP BY title,descr,body HAVING count(*)>1)"""),
                   with_text=scalar("SELECT count(*) FROM uniq WHERE body IS NOT NULL OR descr IS NOT NULL"),
                   text={label:distribution(db,c,"uniq WHERE "+c+">0") for c,label in
                         (("tl","title"),("dl","description"),("bl","body"))},
                   url_day=distribution(db,"urls","daily WHERE published_day<DATE '"+str(cutoff.date())+"'"),
                   urls72=distribution(db,"urls","rolling"), urls24=distribution(db,"new_urls","rolling"))
    print("inventory", summary, flush=True)
    db.execute("""CREATE TABLE captures AS
        WITH changes AS (SELECT cap,lag(title) OVER w t, lag(descr) OVER w d,
          lag(body) OVER w b, lag(pub) OVER w p,title,descr,body,pub
          FROM raw WHERE u IS NOT NULL AND tl>0 AND cap IS NOT NULL
          WINDOW w AS (PARTITION BY src,u ORDER BY cap,fileid,title,descr,body,pub)),
        counts AS (SELECT cap::date collected_day,count(*) n,count(*) FILTER(WHERE t IS NULL) added,
          count(*) FILTER(WHERE t IS NOT NULL AND (t<>title OR d IS DISTINCT FROM descr
          OR b IS DISTINCT FROM body OR p IS DISTINCT FROM pub)) modified FROM changes GROUP BY 1)
        SELECT *,added+modified AS delta FROM counts""")
    export(db,"capture_day","SELECT * FROM captures ORDER BY 1")
    summary.update(changed=distribution(db,"delta","captures WHERE collected_day<DATE '"+str(cutoff.date())+"'"),
                   keys=scalar("SELECT sum(added)::BIGINT FROM captures"))
    write(DOC/"inventory.json", summary)


if __name__ == "__main__":
    if os.environ.get('PHASE2_BACKGROUND'):
        import psutil
        psutil.Process().nice(psutil.BELOW_NORMAL_PRIORITY_CLASS)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("steps", nargs="+", choices=("cut","index","select","profile","build","verify"))
    parser.add_argument("--reuse", action="store_true", help="use cached Phase 0.1 facts for unchanged files")
    parser.add_argument("--as-of", help="inclusive ISO capture time with timezone for cut")
    args = parser.parse_args()
    for step in args.steps:
        if step == "cut":
            cut(args.as_of)
        elif step == "index":
            index(args.reuse)
        elif step == "select":
            select()
        elif step == "build":
            build()
        elif step == "profile":
            select(with_profile=True)
        elif step == "verify":
            verify()
