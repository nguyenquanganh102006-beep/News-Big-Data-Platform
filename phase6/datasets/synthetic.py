"""Seeded balanced bootstrap over complete Gold clusters. No generated business evidence."""
from collections import defaultdict
from datetime import date, timedelta
from hashlib import sha256
import json
import random
from uuid import NAMESPACE_URL, uuid5

import polars as pl

SEED = 60228


def balanced(items, n, rng):
    if n and not items:
        raise ValueError("No cluster available")
    bag = list(items)
    while n:
        rng.shuffle(bag)
        take = min(n,len(bag))
        yield from bag[:take]
        n -= take


def shift_date(day, days):
    return (date.fromisoformat(day)-timedelta(days=days)).isoformat() if day else day


def clone(row, days):
    for field,value in row.items():
        if isinstance(value,date):
            row[field] = value-timedelta(days=days)
    if "incident_date" in row:
        row["incident_date"] = shift_date(row["incident_date"],days)
    return row


def rewrite_evidence(raw, mapping, days):
    # Keep field-level decisions, with all keys and dates relative to the simulated cohort.
    from datetime import datetime
    fields = json.loads(raw)
    for name, entries in fields.items():
        for item in entries:
            if "article_key" in item:
                item["article_key"] = mapping[item["article_key"]]
            for key in ("published_at","field_updated_at"):
                if item.get(key):
                    item[key] = (datetime.fromisoformat(item[key])-timedelta(days=days)).isoformat()
            if name=="incident_date" and item.get("value"):
                item["value"] = shift_date(item["value"],days)
    return json.dumps(fields, ensure_ascii=False, sort_keys=True)


def generate(base, target, seed=SEED):
    if target<=0:
        raise ValueError("Positive population required")
    rng = random.Random(seed)
    prefix = f"phase6-v2-{target}-{seed}"
    events = base["events"].sort("event_id")
    articles,links,reviews = (base[k] for k in ("articles","links","reviews"))
    members = defaultdict(list)
    for event_id, key in links.sort("article_key").select("event_id","article_key").iter_rows():
        members[event_id].append(key)
    pairs, event_rows = [], []
    def add(keys, label, eid, days):
        mapping = {}
        for old in keys:
            new = sha256(f"{prefix}-{label}-{old}".encode()).hexdigest()
            mapping[old] = new
            pairs.append((old,new,eid,days))
        return mapping

    for i,idx in enumerate(balanced(range(events.height),target,rng)):
        days = rng.randint(1,21)
        row = clone(events.row(idx,named=True),days)
        eid = str(uuid5(NAMESPACE_URL,f"{prefix}-{i}"))
        mapping = add(members[row["event_id"]],f"linked-{i}",eid,days)
        row.update(event_id=eid, anchor_article_key=mapping[row["anchor_article_key"]],
                   aggregation_evidence=rewrite_evidence(row["aggregation_evidence"],mapping,days))
        event_rows.append(row)
    n_review = round(target*reviews.height/events.height)
    for i,key in enumerate(balanced(sorted(reviews["article_key"]),n_review,rng)):
        add([key],f"pending-{i}",None,rng.randint(1,21))

    mapping = pl.DataFrame(pairs, schema={"old":pl.String,"new":pl.String,"eid":pl.String,
                                        "days":pl.Int32},orient="row")

    def expand(tbl):
        joined = mapping.join(tbl,left_on="old",right_on="article_key",how="inner",
                              maintain_order="left",validate="m:1")
        exprs = []
        for name,dtype in tbl.schema.items():
            if name=="article_key":
                expr = pl.col("new")
            elif name=="event_id":
                expr = pl.col("eid")
            elif isinstance(dtype,pl.Datetime):
                expr = pl.col(name)-pl.duration(days=pl.col("days"))
            elif name=="incident_date":
                expr = (pl.col(name).str.to_date("%Y-%m-%d")-pl.duration(days=pl.col("days"))).dt.strftime("%Y-%m-%d")
            elif name in ("collected_at","published_at") and dtype==pl.String:
                expr = pl.lit(None,dtype=pl.String)  # raw publisher metadata is not a simulated clock
            elif name=="url":
                expr = pl.lit("https://example.invalid/")+pl.col("new")
            elif name=="title":
                expr = pl.col(name)+" [sim "+pl.col("new").str.slice(0,12)+"]"
            elif name in ("input_fingerprint","config_fingerprint","model_fingerprint"):
                expr = pl.lit("synthetic-")+pl.col("new")
            elif name in ("score_details","evidence_json","extraction_payload"):
                expr = pl.lit('{"synthetic":true}')
            else:
                expr = pl.col(name)
            exprs.append(expr.alias(name))
        return joined.select(exprs)

    article_projection = articles.with_columns(pl.lit('{}').alias("extraction_payload"))
    a = expand(article_projection)
    x = expand(base["extracted"].select(pl.all().exclude("evidence_json"),pl.lit('{}').alias("evidence_json")))
    payload = (x.select("article_key","language","country","country_method","province","district","ward",
                        "road","region","city","incident_date","review_reasons","evidence_json")
               .with_columns(pl.lit(True).alias("synthetic"),pl.lit(None,dtype=pl.Boolean).alias("verified"))
               .select("article_key",pl.struct(pl.all()).struct.json_encode().alias("new_payload")))
    a = (a.join(payload,on="article_key",maintain_order="left",validate="1:1")
         .with_columns(extraction_payload=pl.col("new_payload")).drop("new_payload"))
    background = (base["catalog"].filter(pl.col("is_duplicate") | (pl.col("accident_label")!="accident"))
                  .with_row_index("_i")
                  .with_columns(article_key=pl.lit(prefix+"-bg-")+pl.col("_i").cast(pl.String)).drop("_i"))
    return dict(events=pl.DataFrame(event_rows,schema=events.schema).sort("event_id"),
                articles=a.sort("article_key"),links=expand(links).sort("article_key"),
                reviews=expand(reviews).sort("article_key"),extracted=x.sort("article_key"),
                catalog=pl.concat([background,expand(base["catalog"])],rechunk=False))
