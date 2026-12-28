"""Phase 6 v3 logical dashboard workload. No expected results are read by the adapters."""
from datetime import datetime, timezone, timedelta
import json
from random import Random
import polars as pl

from phase6 import time_kpi, v2
from phase6.integration.contracts import Request
from phase6.inventory import digest
from phase6.v2.calendar import utc, DASHBOARD_TZ, periods
from .native import Plan, run
from .queries import normalize, METRICS

GEO=("country","region","province","city","country_method")
SEARCH=("event_id","country","city","first_published_at","article_count",*METRICS)
COUNT=("count",None)
STATS={"events":COUNT,"known_any":("sum","p_known"),"total_fatalities":("sum","p_d"),
       "total_injuries":("sum","p_i"),"total_fatalities_known":("count","p_d"),
       "total_injuries_known":("count","p_i")}


def requests(frames,seed=42):
    """Stable even if underlying storage changes the order of physical rows."""
    rnd=Random(seed)
    e=frames["events"]
    dates=e["first_published_at"].drop_nulls().sort()
    end=(dates[-1].date()+timedelta(days=1)) if len(dates) else time_kpi.AS_OF
    countries=sorted(set(e["country"].drop_nulls()))
    eid=rnd.choice(sorted(e["event_id"]))
    country=rnd.choice(countries) if countries else "__absent__"
    return [
        ("Q1",{}),("Q2",{"grain":"day"}),("Q2",{"grain":"week","axis":"occurred"}),
        ("Q2",{"grain":"month"}),("Q2",{"compare":True,"mark":time_kpi.PUBLISHED.isoformat()}),
        ("Q3",{}),("Q3",{"country":country}),("Q4",{}),("Q5",{"grain":"month"}),("Q6",{}),
        ("Q7",{"limit":20}),("Q7",{"start":(end-timedelta(days=7)).isoformat(),
                                  "end":end.isoformat(),"limit":10}),
        ("Q7",{"term":"crash","language":"en","fatal_min":1,"sort":"-total_fatalities","offset":5}),
        ("Q7",{"term":"tai nan","fold":True,"country":"Vietnam","language":"vi","source":"tuoitre"}),
        ("Q7",{"vehicle":"ô tô","casualty":"positive"}),("Q8",{"event_id":eid}),
        ("Q9",{}),("AQ6.H2",v2.catalog()["AQ6.H2"]["params"])]


def filters(q):
    event=[]
    article=[]
    day="p_incident" if q.axis=="occurred" else {"UTC":"p_utc",DASHBOARD_TZ:"p_local"}[q.timezone]
    if q.start:
        event.append((day,">=",q.start))
    if q.end:
        event.append((day,"<",q.end))
    for key in GEO[:-1]:
        if getattr(q,key) is not None:
            event.append((key,"=",getattr(q,key)))
    if q.fatal_min is not None:
        event.append(("p_d",">=",q.fatal_min))
    if q.injury_min is not None:
        event.append(("p_i",">=",q.injury_min))
    if q.casualty=="missing":
        event.append(("p_missing","=",True))
    elif q.casualty=="confirmed_zero":
        event.extend([("p_d","=",0),("p_i","=",0)])
    elif q.casualty=="positive":
        event.append(("p_positive","=",True))
    if q.vehicle is not None:
        event.append(("p_vehicle","contains","|"+q.vehicle.encode().hex()+"|"))
    for key in ("source","language"):
        if getattr(q,key) is not None:
            article.append((key,"=",getattr(q,key)))
    if q.term:
        article.append(("p_fold" if q.fold else "p_text","contains",normalize(q.term,q.fold)))
    return event,article,day


def _h2(fetch,cases):
    total=fetch(Plan("events",(),measures={"n":COUNT}))[0]["n"]
    out=[]
    for p in cases:
        args=dict(p)
        multi=args.pop("multi",False)
        other=[(key,"=",args.pop(key)) for key in METRICS if key in args]
        event,article,_=filters(Request(timezone="UTC",**args))
        if multi:
            event.append(("article_count",">=",2))
        matches=fetch(Plan("events",("event_id",),event+other,
                           ("event_id","articles","p_member",article),
                           order=(("first_published_at",True),("event_id",False))))
        ids=[r["event_id"] for r in matches]
        out.append(dict(params=p,count=len(ids),fraction=len(ids)/total if total else None,
                        ids_sha256=digest(ids),page=ids[:10]))
    return out


def _iso(t):
    if isinstance(t,int):
        t=datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(microseconds=t)
    return utc(t).isoformat() if t is not None else None


def _detail(fetch,schemas,events,eid):
    if not events:
        return []
    event=events[0]
    for k,dtype in schemas["events"].items():
        if isinstance(dtype,pl.Datetime):
            event[k]=_iso(event[k])
    decisions={r["article_key"]:r["decision"] for r in fetch(
        Plan("links",("article_key","decision"),[("event_id","=",eid)]))}
    cols=("article_key","source","title","url","published_at","extraction_payload")
    members=fetch(Plan("articles",cols,[("p_member","=",eid)],order=(("article_key",False),)))
    if len(members)!=event["article_count"] or len(members)!=len(decisions):
        raise ValueError("Incomplete membership")
    for member in members:
        member["published_at"]=_iso(member["published_at"])
        member["decision"]=decisions[member["article_key"]]
        payload=json.loads(member.pop("extraction_payload"))
        member.update({k:payload.get(k) for k in ("evidence_json","verified","review_reasons")})
    return [dict(event=event,members=members)]


def _rates(row):
    row["known_any"]=row["known_any"] or 0
    for key in METRICS:
        if not row[key+"_known"]:
            row[key]=None
    return time_kpi.with_rates(row)


def _comparison(group,mark,q,day):
    out=[]
    mark=utc(mark)
    for grain in ("day","week","month"):
        pair={}
        for label,(start,end) in zip(("current","previous"),periods(mark,grain,q.mode,q.timezone)):
            rows=group((),STATS|{"observed_days":("distinct",day)},
                       [("first_published_at",">=",start),("first_published_at","<",end)])
            pair[label]=dict(_rates(rows[0]),start=start.isoformat(),end=end.isoformat())
        for key in ("events",*METRICS):
            a,b=[v[key] for v in pair.values()]
            delta=a-b if a is not None and b is not None else None
            row=dict(mode=q.mode,grain=grain,timezone=q.timezone,metric=key,is_complete=q.mode=="complete",
                     watermark=mark.isoformat(),current=a,previous=b,delta=delta,
                     delta_pct=100*delta/b if b and delta is not None else None)
            for label,period in pair.items():
                for name in ("start","end","observed_days","known_any","coverage_any",
                             "total_fatalities_coverage","total_injuries_coverage"):
                    row[label+"_"+name]=period[name]
            out.append(row)
    return out


def _pipeline(fetch):
    bins=fetch(Plan("catalog",("is_duplicate","accident_label"),measures={"n":COUNT}))
    labels={r["accident_label"]:r["n"] for r in bins if not r["is_duplicate"]}
    n=sum(r["n"] for r in bins)
    def count(name):
        return fetch(Plan(name,(),measures={"n":COUNT}))[0]["n"]
    return dict(silver=n,duplicates=n-sum(labels.values()),retained=sum(labels.values()),labels=labels,
                linked=count("links"),pending=count("reviews"),events=count("events"))


def query(engine,snap,qid,params,*,runner=run):
    def fetch(plan):
        return runner(engine,snap,plan)

    if qid=="AQ6.H2":
        return _h2(fetch,params if isinstance(params,list) else [params])
    args=dict(params)
    mark=args.pop("mark",None)
    compare=args.pop("compare",False)
    eid=args.pop("event_id",None)
    q=Request(**args)
    event,article,day=filters(q)
    if mark:
        event.append(("first_published_at","<",utc(mark)))
    if eid is not None:
        if not isinstance(eid,str):
            raise ValueError("Expected an event ID string")
        event.append(("event_id","=",eid))
    semi=("event_id","articles","p_member",article) if article else None
    bucket=day if q.grain=="day" else day+"_"+q.grain

    def group(keys,measures,extra=()):
        return fetch(Plan("events",keys,event+list(extra),semi,measures))

    if qid in ("Qsummary","Q1"):
        stats=_rates(group((),STATS|{"publisher":("sum","p_publisher"),
                                     "incident_known":("count","incident_date"),
                                     "country_known":("count","country")})[0])
        stats["publisher"]=stats["publisher"] or 0
        if qid=="Q1":
            stats["articles"]=fetch(Plan("articles",(),measures={"n":COUNT}))[0]["n"]
        return [stats]
    if qid=="Q2":
        if compare:
            return _comparison(group,mark,q,day)
        rows=group((bucket,),STATS,[(bucket,"!=",None)])
        rows.sort(key=lambda x:x[bucket])
        for row in rows:
            row.update(axis=q.axis,grain=q.grain,start=row.pop(bucket))
            _rates(row)
        return rows
    if qid in ("Q3","Qgeo"):
        rows=group(GEO,STATS if qid=="Q3" else {"events":COUNT})
        if qid=="Q3":
            rows=[_rates(row) for row in rows]
        return sorted(rows,key=lambda r:(-r["events"],*((r[k] is not None,r[k]) for k in GEO)))
    if qid in ("Q4","Q5"):
        dims=("p_severity",) if qid=="Q4" else (bucket,"country","p_severity")
        rows=group(dims,STATS)
        for r in rows:
            r["severity"]=r.pop("p_severity")
            if qid=="Q5":
                r["start"]=r.pop(bucket)
            _rates(r)
        return sorted(rows,key=lambda r:(r.get("start") or "",r.get("country") is not None,
                                         r.get("country") or "",r["severity"]))
    if qid in ("Q6","Qsourcecoverage"):
        joined=("p_member","events","event_id",event)
        if qid=="Qsourcecoverage":
            return fetch(Plan("articles",(),article+[("source","!=",None)],joined,
                              {"events":("distinct","p_member")}))
        rows=fetch(Plan("articles",("source",),article,joined,{"articles":COUNT,"events":("distinct","p_member")}))
        return sorted(rows,key=lambda r:(r["source"] is not None,r["source"]))
    if qid=="Q7":
        key=q.sort.lstrip("-")
        key={"total_fatalities":"p_d","total_injuries":"p_i"}.get(key,key)
        order=[(key,q.sort.startswith("-"))]
        if key!="event_id":
            order.append(("event_id",False))
        rows=fetch(Plan("events",SEARCH,event,semi,order=order,page=(q.offset,q.limit)))
        for r in rows:
            r["first_published_at"]=_iso(r["first_published_at"])
            for k in METRICS:
                if r[k] is not None and r[k]<0:
                    r[k]=None
        return rows
    if qid=="Q8":
        if not eid:
            raise ValueError("event_id required")
        rows=fetch(Plan("events",tuple(snap.schemas["events"]),event,semi))
        return _detail(fetch,snap.schemas,rows,eid)
    if qid=="Qpipeline":
        return [_pipeline(fetch)]
    if qid in ("Q9","Qquality"):
        obs=group((),STATS|{"location_known":("sum","p_location")})[0]
        n=obs["events"]
        missing=dict(location=n-(obs["location_known"] or 0),fatalities=n-obs["total_fatalities_known"],
                     injuries=n-obs["total_injuries_known"],
                     vehicles=group((),{"n":COUNT},[("p_vehicle","=","")])[0]["n"],
                     incident_date=group((),{"n":COUNT},[("p_no_date","=",True)])[0]["n"])
        row=dict(records=n,layer="Gold",dimension="all",**missing,
                 **{k+"_missing_rate":v/n if n else None for k,v in missing.items()})
        if qid=="Q9":
            row["pipeline"]=_pipeline(fetch)
        return [row] if n else []
    raise NotImplementedError(qid)


def reference_query(frames,qid,params):
    """Independent, untimed oracle over source frames including the actual update revision."""
    from phase6.benchmark.queries import search_cases
    from phase6.integration.analytics_service import _filter, _json
    from phase6.v2.calendar import compare
    from phase6 import layers, reference
    from collections import Counter

    e,a,l=(frames[n] for n in ("events","articles","links"))
    if qid=="AQ6.H2":
        return list(search_cases(e,a,l,params if isinstance(params,list) else [params]))
    args=dict(params)
    eid=args.pop("event_id",None)
    mark=args.pop("mark",None)
    if args.pop("compare",False):
        q=Request(**args)
        return compare(e,mark,q.timezone,[q.mode])
    q=Request(**args)
    e,matching=_filter(e,a,l,q)
    if qid=="Q1":
        return [dict(time_kpi.totals(e),articles=len(a),publisher=e.filter(country_method="publisher_default").height,
                     incident_known=len(e)-e["incident_date"].null_count(),
                     country_known=len(e)-e["country"].null_count())]
    if qid in ("Q2","Q3","Q4","Q5"):
        stamp=(pl.col("first_published_at").dt.convert_time_zone(q.timezone).dt.date()
               if q.axis=="reported" else pl.col("incident_date").str.to_date("%Y-%m-%d",strict=False))
        if qid in ("Q2","Q5"):
            e=e.with_columns(stamp.dt.truncate(time_kpi.BUCKETS[q.grain]).cast(pl.String).alias("start"))
        if qid in ("Q4","Q5"):
            e=e.with_columns(pl.struct(*METRICS).map_elements(
                lambda x:time_kpi.classify(*(x[k] for k in METRICS)),return_dtype=pl.String).alias("severity"))
        if qid=="Q2":
            e=e.drop_nulls("start").with_columns(pl.lit(q.axis).alias("axis"),pl.lit(q.grain).alias("grain"))
        dims={"Q2":["axis","grain","start"],"Q3":list(GEO),"Q4":["severity"],
              "Q5":["start","country","severity"]}[qid]
        rows=e.group_by(dims).agg(*time_kpi.aggregate()).sort(dims).to_dicts()
        if qid=="Q3":
            rows.sort(key=lambda x:-x["events"])
        return [time_kpi.with_rates(r) for r in rows]
    if qid=="Q6":
        return (l.join(e.select("event_id"),on="event_id",how="semi")
                .join(matching.select("article_key","source"),on="article_key")
                .group_by("source").agg(pl.len().alias("articles"),pl.col("event_id").n_unique().alias("events"))
                .sort("source").to_dicts())
    if qid=="Q7":
        key=q.sort.lstrip("-")
        keys=[key,"event_id"] if key!="event_id" else [key]
        return _json(e.sort(keys,descending=[q.sort.startswith("-")]+[False]*(len(keys)-1),
                            nulls_last=True).slice(q.offset,q.limit).select(*SEARCH).to_dicts())
    if qid=="Q8":
        return [_json(reference.detail(e,a,l,eid))] if e.filter(event_id=eid).height else []
    if qid=="Q9":
        y=frames["catalog"]
        kept=y.filter(~pl.col("is_duplicate"))
        result=dict(silver=len(y),duplicates=len(y)-len(kept),retained=len(kept),
                    labels=dict(Counter(kept["accident_label"])),linked=len(l),
                    pending=len(frames["reviews"]),events=len(e))
        return [dict(r,pipeline=result) for r in layers.missing(e,"Gold",None)] if len(e) else []
    raise NotImplementedError(qid)
