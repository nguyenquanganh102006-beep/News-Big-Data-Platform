"""Client-side logical projections. Always charged as hybrid, never reported as native."""
import json
from collections import Counter,defaultdict
from zoneinfo import ZoneInfo
import polars as pl

from phase6.inventory import digest,ROOT,RUN
from phase6 import layers,geo,time_kpi
from phase6.reference import validate
from phase6.v2.calendar import periods, DASHBOARD_TZ


def read_back(engine,frames):
    """AQ0 verifies each typed column and row before checking the input manifest."""
    actual={}
    for name, source in frames.items():
        table=engine.read_table(name)
        keys=["event_id" if name=="events" else "article_key"]
        if table.schema!=source.schema or not table.sort(keys).equals(source.sort(keys)):
            raise ValueError(f"Logical table mismatch: {name}")
        actual[name]=table
    m=json.loads((ROOT/"data/manifest.json").read_bytes())
    return [validate(*(actual[n] for n in ("events","articles","links","reviews"))) |
            dict(checksum=m["checksum"],schema_hash=digest(m["schemas"]))]


def search_cases(e,a,l,cases):
    members=defaultdict(list)
    for key,source,lang,eid in a.join(l,on="article_key").select(
            "article_key","source","language","event_id").iter_rows():
        members[eid].append(dict(source=source,language=lang))
    def match(row,p):
        stamp=row["first_published_at"]
        for k,v in p.items():
            if k in ("source","language"):
                continue
            if k=="start":
                if not stamp or stamp.date().isoformat()<v:
                    return False
            elif k=="end":
                if not stamp or stamp.date().isoformat()>=v:
                    return False
            elif k=="multi":
                if row["article_count"]<2:
                    return False
            elif k=="vehicle":
                if v not in json.loads(row["vehicles_involved"] or "[]"):
                    return False
            elif k=="fatal_min":
                if row["total_fatalities"] is None or row["total_fatalities"]<v:
                    return False
            elif row[k]!=v:
                return False
        return any(all(k not in p or p[k]==v for k,v in member.items())
                   for member in members[row["event_id"]])
    rows=e.sort(["first_published_at","event_id"],descending=[True,False],nulls_last=True).to_dicts()
    for p in cases:
        ids=[r["event_id"] for r in rows if match(r,p)]
        yield dict(params=p,count=len(ids),fraction=len(ids)/len(rows),ids_sha256=digest(ids),page=ids[:10])


def detail(e,a,l,eid):
    row=e.filter(event_id=eid).row(0,named=True)
    docs=[]
    for member in a.join(l.filter(event_id=eid),on="article_key").sort("article_key").iter_rows(named=True):
        body=json.loads(member["extraction_payload"])
        docs.append({k:member[k] for k in ("article_key","title","url","published_at","decision","source")} |
                    {k:body.get(k) for k in ("evidence_json","verified","review_reasons")})
    if len(docs)!=row["article_count"]:
        raise ValueError("Broken relationship")
    return dict(event=row,members=docs)


def comparison(events,mark=time_kpi.PUBLISHED,tz=DASHBOARD_TZ):
    # Shared civil boundaries, independent row aggregation on the candidate projection.
    fields=("total_fatalities","total_injuries")
    times=events.select("first_published_at",*fields).rows()
    for mode in ("complete","elapsed"):
        for grain in ("day","week","month"):
            groups={}
            for label,(start,end) in zip(("current","previous"),periods(mark,grain,mode,tz)):
                rows=[r for r in times if r[0] and start<=r[0]<end]
                n=len(rows)
                data=dict(events=n,start=start.isoformat(),end=end.isoformat(),
                          observed_days=len({r[0].astimezone(ZoneInfo(tz)).date() for r in rows}),
                          known_any=sum(any(x is not None and x>=0 for x in r[1:]) for r in rows))
                data["coverage_any"]=data["known_any"]/n if n else None
                for j,col in enumerate(fields,1):
                    values=[r[j] for r in rows if r[j] is not None and r[j]>=0]
                    data[col]=sum(values) if values else None
                    data[col+"_coverage"]=len(values)/n if n else None
                groups[label]=data
            for metric in ("events",*fields):
                a,b=[v[metric] for v in groups.values()]
                gap=None if a is None or b is None else a-b
                yield dict(mode=mode,grain=grain,timezone=tz,metric=metric,is_complete=mode=="complete",
                           watermark=mark.isoformat(),current=a,previous=b,delta=gap,
                           delta_pct=100*gap/b if b and gap is not None else None,
                           **{label+"_"+key:value for label,g in groups.items()
                              for key,value in g.items() if key not in ("events",*fields)})


def hybrid(engine,qid,params,frames):
    read=engine.read_table
    k=qid.split(".")[-1]
    if k=="AQ0":
        return read_back(engine,frames)
    if k=="I2":
        return layers.bronze()[1]
    e=read("events")
    if k=="A5":
        return list(comparison(e))
    if k=="B4":
        return time_kpi.weekdays(e["incident_date"].str.to_date("%Y-%m-%d",strict=False).drop_nulls().to_list())
    if k=="B6":
        subset=e.filter((pl.col("country")=="Vietnam")&(pl.col("country_method")!="publisher_default"))
        return time_kpi.holidays(subset.with_columns(
            pl.col("incident_date").str.to_date("%Y-%m-%d",strict=False).alias("occurred")))
    if k in {"C2","C3","C4","C5"}:
        return geo.run(e,None,None)[k]["rows"]
    a,l=read("articles"),read("links")
    if k=="H2":
        return list(search_cases(e,a,l,params))
    if k=="H3":
        obj=detail(e,a,l,params)
        return [dict(event_id=params,members=len(obj["members"]),detail_sha256=digest(obj))]
    if k=="F4":
        times=l.join(a,on="article_key").group_by("event_id").agg(
            pl.col("published_at").min().alias("lo"),pl.col("published_at").max().alias("hi"),
            pl.len().alias("n"),pl.col("published_at").count().alias("known"))
        times=times.filter(pl.col("n")==pl.col("known")).with_columns(
            ((pl.col("hi")-pl.col("lo")).dt.total_microseconds()/3600000000).alias("hours"))
        out=[]
        for label,frame in [("all",times),("multiple",times.filter(pl.col("n")>1))]:
            x=frame["hours"]
            bins=[("0",0),("(0,4]",4),("(4,24]",24),("(24,72]",72),(">72",float("inf"))]
            low=-1
            for name,high in bins:
                out.append(dict(group=label,hours_bin=name,events=((x>low)&(x<=high)).sum(),
                    valid=len(x),maximum=x.max(),mean=x.mean(),median=x.median(),p95=x.quantile(.95,"linear"),
                    over_72h=(x>72).sum(),share_4h=(x<=4).mean(),share_72h=(x<=72).mean(),
                    event_id=None,hours=None))
                low=high
        for eid,span in times.filter(pl.col("hours")>72).select("event_id","hours").iter_rows():
            out.append(dict.fromkeys(out[0])|dict(group="detail",event_id=eid,hours=span))
        return out
    y=read("catalog")
    kept=y.filter(~pl.col("is_duplicate"))
    if k=="F2":
        out=[]
        languages=defaultdict(set)
        for eid,lang in l.join(a,on="article_key").select("event_id","language").iter_rows():
            languages[eid].add((lang or "unknown").lower())
        for name,values in [("silver",kept["language"]),("gold_article",a["language"]),
                            ("event",["+".join(sorted(s)) for s in languages.values()])]:
            counts=Counter((v or "unknown").lower() for v in values)
            for lang in sorted(set(counts)|{"vi","en","unknown"}):
                out.append(dict(level=name,language=lang,count=counts[lang],population=len(values),
                                share=counts[lang]/len(values)))
        return out
    if k=="G1":
        x=read("extracted").join(a.select("article_key"),on="article_key",how="semi")
        src=l.join(a,on="article_key").select("event_id","source").unique()
        out=[]
        for level,frame,dims in [("Silver",x,[None,"source","language"]),("Gold",e,[None,"languages"]),
                                ("Gold",e.join(src,on="event_id"),["source"])]:
            for dim in dims:
                out.extend(dict(source=None,language=None,languages=None)|r for r in layers.missing(frame,level,dim))
        return out
    if k=="I1":
        b,_=layers.bronze()
        out=[dict(snapshot=b["snapshot"],stage=s,count=b[s])
             for s in ("physical","discovery_rows","captures","usable","unique_urls")]
        data=dict(silver=len(y),duplicate=len(y)-len(kept),retained=len(kept),
                  linked_articles=len(l),events=len(e),pending_review=len(read("reviews")))
        data.update(Counter(kept["accident_label"]))
        return out+[dict(snapshot=RUN,stage=s,count=n) for s,n in data.items()]
    raise NotImplementedError(qid)
