"""Native physical execution for the dashboard workload. Identifiers supplied by plans only."""
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
import re

import polars as pl


@dataclass
class Plan:
    table: str
    fields: tuple
    filters: tuple = ()
    # left field, right table, right field, right predicates
    semi: tuple | None = None
    # alias -> (function, column). When present fields are group keys.
    measures: dict | None = None
    order: tuple = ()
    page: tuple | None = None


def micros(dt):
    return (dt - datetime(1970,1,1,tzinfo=timezone.utc)) // timedelta(microseconds=1)


def _lazy(engine,snap,p):
    def scan(name,conditions):
        from phase6.synchronization.changes import key
        files=engine._path(snap,name)
        pk=key(name)
        for field,op,val in conditions:
            if field==pk and op=="=" and val is not None:
                bucket=(pl.Series([val]).hash(seed=6)%len(files)).item()
                files=[f for f in files if f.name==f"{name}-{bucket}.parquet"]
                break
        df=pl.scan_parquet(files,hive_partitioning=False)
        for key,op,val in conditions:
            x=pl.col(key)
            if op=="contains":
                test=x.str.contains(val,literal=True)
            elif val is None:
                test=x.is_null() if op=="=" else x.is_not_null()
            else:
                test={"=":x.eq,"<":x.lt,">=":x.ge,"!=":x.ne}[op](val)
            df=df.filter(test)
        return df
    df=scan(p.table,p.filters)
    if p.semi:
        left,name,right,conditions=p.semi
        df=df.join(scan(name,conditions).select(right),left_on=left,right_on=right,how="semi")
    if p.measures:
        exprs=[]
        for alias,(op,col) in p.measures.items():
            x=pl.col(col) if col else None
            expr=pl.len() if col is None else {"sum":x.sum,"count":x.count,"distinct":x.n_unique}[op]()
            exprs.append(expr.alias(alias))
        df=df.group_by(p.fields).agg(*exprs) if p.fields else df.select(*exprs)
    if p.order:
        df=df.sort([k for k,_ in p.order],descending=[d for _,d in p.order],nulls_last=True)
    if p.page:
        df=df.slice(*p.page)
    df=df.select(*p.fields,*(p.measures or {}))
    engine._thread.last=df
    return df.collect().to_dicts()


def _sql(engine,snap,p):
    from .clickhouse import ClickHouse
    from .trino import Trino
    ch=isinstance(engine,ClickHouse)
    trino=isinstance(engine,Trino)
    args={} if ch else []

    def param(x):
        if isinstance(x,datetime) and (trino or ch):
            x=micros(x)
        if ch:
            tag="v"+str(len(args))
            args[tag]=x
            kind="String" if isinstance(x,str) else "Bool" if isinstance(x,bool) else "Int64"
            return "{"+tag+":"+kind+"}"
        args.append(x)
        return "?"

    def where(conditions):
        result=[]
        for key,op,val in conditions:
            field=f'"{key}"'
            if op=="contains":
                func="position" if ch else "strpos"
                result.append(f"{func}({field},{param(val)})>0")
            elif val is None:
                result.append(field+(" IS NULL" if op=="=" else " IS NOT NULL"))
            else:
                result.append(f"{field}{op}{param(val)}")
        return result

    columns=[f'"{k}"' for k in p.fields]
    groups=", ".join(columns)
    for key,(op,col) in (p.measures or {}).items():
        field=f'"{col}"' if col else "*"
        expr=f"count(DISTINCT {field})" if op=="distinct" else f"{op}({field})"
        columns.append(f'{expr} AS "{key}"')
    sql="SELECT "+", ".join(columns)+" FROM "+engine._table(snap,p.table)
    cond=where(p.filters)
    if p.semi:
        left,name,right,filters=p.semi
        sub=f'SELECT "{right}" FROM '+engine._table(snap,name)
        sub+=" WHERE "+" AND ".join(where(filters)+[f'"{right}" IS NOT NULL'])
        cond.append(f'"{left}" IN ({sub})')
    if cond:
        sql+=" WHERE "+" AND ".join(cond)
    if groups and p.measures:
        sql+=" GROUP BY "+groups
    if p.order:
        sql+=" ORDER BY "+", ".join(f'"{key}" '+("DESC" if desc else "ASC")+" NULLS LAST"
                                    for key,desc in p.order)
    if p.page:
        start,size=p.page
        sql+=f" OFFSET {start} LIMIT {size}" if trino else f" LIMIT {size} OFFSET {start}"
    engine._thread.last=sql,args
    keys=(*p.fields,*(p.measures or {}))
    return [dict(zip(keys,row,strict=True)) for row in engine._query(sql,args)]


def _mongo(engine,snap,p):
    def match(conditions):
        terms=[]
        for key,op,val in conditions:
            if isinstance(val,datetime):
                val=micros(val)
            if op=="contains":
                terms.append({key:{"$regex":re.escape(val)}})
            else:
                operator={"=":"$eq","!=":"$ne",">=":"$gte","<":"$lt"}[op]
                terms.append({key:{operator:val}})
        return [{"$match":{"$and":terms}}] if terms else []

    pipe=match(p.filters)
    if p.semi:
        left,name,right,filters=p.semi
        pipe.extend([{"$lookup":{"from":name,"localField":left,"foreignField":right,
                                 "pipeline":match(filters)+[{"$limit":1},{"$project":{"_id":1}}],
                                 "as":"_joined"}},
                     {"$match":{"_joined.0":{"$exists":True}}}])
    project={"_id":0,**dict.fromkeys(p.fields,1)}
    if p.measures:
        group={"_id":{k:"$"+k for k in p.fields} or None}
        project={"_id":0,**{k:"$_id."+k for k in p.fields}}
        for key,(op,col) in p.measures.items():
            if op=="distinct":
                group[key]={"$addToSet":"$"+col}
                project[key]={"$size":"$"+key}
            else:
                value=1 if not col else "$"+col
                if op=="count" and col:
                    value={"$cond":[{"$ne":[{"$ifNull":[value,None]},None]},1,0]}
                group[key]={"$sum":value}
                project[key]=1
        pipe.extend([{"$group":group},{"$project":project}])
    if p.order:
        sort={}
        for key,desc in p.order:
            if not desc and key!="event_id":
                pipe.append({"$set":{"_null":{"$eq":[{"$ifNull":["$"+key,None]},None]}}})
                sort["_null"]=1
            sort[key]=-1 if desc else 1
        pipe.append({"$sort":sort})
    if p.page:
        start,size=p.page
        if start:
            pipe.append({"$skip":start})
        pipe.append({"$limit":size})
    if not p.measures:
        pipe.append({"$project":project})
    engine._thread.last=p.table,pipe
    rows=list(engine.client[snap.key][p.table].aggregate(pipe,allowDiskUse=True))
    if not rows and p.measures and not p.fields:
        return [dict.fromkeys(p.measures,0)]
    return rows


def run(engine,snap,p):
    from .sql import SQL
    from .polars import Polars
    if isinstance(engine,SQL):
        return _sql(engine,snap,p)
    if isinstance(engine,Polars):
        return _lazy(engine,snap,p)
    return _mongo(engine,snap,p)
