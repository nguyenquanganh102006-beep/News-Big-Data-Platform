import json
from hashlib import sha256
from datetime import datetime
from pathlib import Path

import polars as pl

RUN = "20261201_101702_b5297a0d"
SILVER = Path("data/silver/bilingual") / RUN
GOLD = Path("data/gold/bilingual") / RUN / "canonical.duckdb"
ROOT = Path("phase6")
STAMP = Path("data_artifacts/dashboard_snapshots") / ("bilingual_"+RUN) / "manifest.json"


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str,
                      allow_nan=False, separators=(",", ":"))


def digest(value):
    return sha256(encode(value).encode()).hexdigest()


def checksum(path):
    h = sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(524288), b""):
            h.update(chunk)
    return h.hexdigest()


def read():
    import duckdb
    meta = json.loads(STAMP.read_text(encoding="utf8"))
    files = {str(f.as_posix()): checksum(f) for f in
             (GOLD, SILVER/"catalog.parquet", SILVER/"extracted.parquet")}
    if (meta["run_id"] != RUN or files[GOLD.as_posix()] != meta["gold_files"]["batch"]["snapshot_sha256"]
            or files[(SILVER/"catalog.parquet").as_posix()] != meta["catalog_sha256"]):
        raise ValueError("Snapshot drift")
    with duckdb.connect(str(GOLD), read_only=True, config={"threads":1,"memory_limit":"384MB"}) as db:
        db.execute("SET TimeZone='UTC'")
        def table(name, key):
            return pl.from_arrow(db.execute(f"select * from canonical_{name}").to_arrow_table()).sort(key)
        e = table("dashboard_events", "event_id")
        a = table("articles", "article_key")
        keys = "country region city road incident_date language country_method publisher_country".split()
        a = a.hstack(pl.DataFrame([tuple(payload.get(k) for k in keys)
                         for payload in map(json.loads,a["extraction_payload"])],
                         schema={k:pl.String for k in keys}, orient="row"))
        l = table("event_articles", "article_key")
        r = pl.from_arrow(db.execute("select article_key,status,reasons from canonical_match_reviews order by article_key").to_arrow_table())
        mid, cfg = db.execute("select run_id,config from canonical_event_runs").fetchone()
        cross = db.execute("""select count(distinct event_id), sum(total_fatalities),
          sum(total_injuries), sum(article_count) from canonical_events""").fetchone()
    def method(raw):
        return next((x.get("country_method") for x in json.loads(raw).get("country", [])
                     if x.get("selected")), None)
    e = e.with_columns(pl.Series("country_method",list(map(method,e["aggregation_evidence"]))))
    x = pl.read_parquet(SILVER/"extracted.parquet", columns=[
        "article_key","language","source","published_at","extraction_version","review_reasons",
        "incident_date","incident_time_text","location_text","country","country_method","city",
        "province","district","region","ward","road","vehicles","fatalities","injuries","evidence_json"])
    y = pl.read_parquet(SILVER/"catalog.parquet", columns=[
        "article_key","source","language","is_duplicate","accident_label","published_at","pub_date","duplicate_status",
        "collected_at","filter_version","duplicate_algorithm"])
    keep = y.filter((~pl.col("is_duplicate").fill_null(False)) & (pl.col("accident_label")=="accident"))
    if set(keep["article_key"]) != set(a["article_key"]) or not set(a["article_key"]) <= set(x["article_key"]):
        raise ValueError("Cohort mismatch")
    facts = x.join(a.select("article_key","country","fatalities","injuries","source","language"),on="article_key")
    changes = {k:int(facts[k].ne_missing(facts[k+"_right"]).sum())
               for k in ("country","fatalities","injuries","source","language")}
    if cross != (e.height,e["total_fatalities"].sum(),e["total_injuries"].sum(),l.height):
        raise ValueError("Independent SQL check failed")
    manifest = dict(snapshot_id=RUN,run_id=mid,publication=meta["published_at"],
        inputs=files,checksum=digest(files),pointer=STAMP.as_posix(),
        reference_base_commit="90518a473f10c36624a019ae87c5b8843f2973dc",
        source_commit=meta.get("commit"),models=json.loads(cfg),
        extractors=sorted(x["extraction_version"].drop_nulls().unique().to_list()),
        aggregation=e["aggregation_version"].unique().sort().to_list(),
        counts=meta["pipeline_counts"],provisional_declared_sha256=meta["gold_files"]["streaming"]["snapshot_sha256"],
        merged=None,sql_check=cross,silver_gold_differences=changes,
        limits=["canonical only","provisional metadata only","independent Bronze census",
                "publication commit unknown unless in manifest","no verified scene coordinates"])
    frames = dict(events=e,articles=a,links=l,reviews=r,extracted=x,catalog=y)
    manifest["schemas"] = {k:{n:str(t) for n,t in v.schema.items()} for k,v in frames.items()}
    manifest["rows"] = {k:v.height for k,v in frames.items()}
    manifest["gold_first_publication_utc"] = [str(e["first_published_at"].min()),str(e["first_published_at"].max())]
    manifest["silver_after_snapshot"] = (y["pub_date"]>datetime.fromisoformat(meta["published_at"])).sum()
    manifest["country_provenance"] = dict(sorted(e["country_method"].value_counts().iter_rows()))
    manifest["gold_review_flags"] = dict(sorted(e["review_reasons"].value_counts().iter_rows()))
    manifest["silver_review_flags"] = dict(sorted(x["review_reasons"].explode().drop_nulls().value_counts().iter_rows()))
    return frames, manifest


def audit(frames):
    rows = []
    for name, frame in frames.items():
        for k, s in frame.to_dict(as_series=True).items():
            vals = s.drop_nulls()
            if isinstance(s.dtype,pl.List):
                vals = vals.list.join("|")
            if vals.dtype == pl.String:
                vals = vals.filter(~vals.str.strip_chars().is_in(["","[]","{}","null"]))
            counts = vals.value_counts(sort=True).sort(["count",vals.name],descending=[True,False]).head(3)
            private = any(t in k for t in ("payload","evidence","url","title","description","details",
                                           "article_key","fingerprint","location","reasons","flags"))
            dist = [(digest(v)[:12] if private else str(v)[:65],n) for v,n in counts.iter_rows()]
            invalid = outlier = None
            if s.dtype.is_numeric() and len(vals):
                invalid = int((vals < (1 if k=="article_count" else 0)).sum())
                q1,q3 = vals.quantile(.25),vals.quantile(.75)
                outlier = int(((vals < q1-1.5*(q3-q1))|(vals > q3+1.5*(q3-q1))).sum())
            if k=="incident_date":
                invalid = vals.str.to_date("%Y-%m-%d",strict=False).null_count()
            if k=="last_published_at":
                invalid = (s<frame["first_published_at"]).sum()
            interval = [str(vals.min()),str(vals.max())] if len(vals) and (s.dtype.is_temporal() or s.dtype.is_numeric()) else None
            rows.append(dict(source=name,field=k,type=str(s.dtype),total=len(s),nulls=s.null_count(),
                             missing_rate=1-len(vals)/len(s),invalid=invalid,distinct=vals.n_unique(),
                             top=encode(dist),range=encode(interval),outlier_iqr=outlier))
    return rows
