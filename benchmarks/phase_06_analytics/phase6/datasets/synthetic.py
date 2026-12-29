"""Seeded balanced bootstrap over complete Gold clusters. No generated business evidence."""
from collections import defaultdict
from datetime import date, datetime, timedelta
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


def clone_payload(row):
    raw = row["extraction_payload"]
    if raw is None:
        return None
    # Raw publisher fields and evidence remain source observations.
    obj = json.loads(raw.replace(row["old"],row["new"]) if len(row["old"])>=32 else raw)
    if "article_key" in obj:
        obj["article_key"] = row["new"]
    if obj.get("incident_date"):
        obj["incident_date"] = shift_date(obj["incident_date"],row["days"])
    for field in ("published_at","collected_at"):
        if obj.get(field) and isinstance(obj[field],str):
            try:
                obj[field] = (datetime.fromisoformat(obj[field].replace("Z","+00:00")) -
                              timedelta(days=row["days"])).isoformat()
            except ValueError:
                pass  # Raw, non-ISO publisher text is preserved.
    if obj.get("input_fingerprint"):
        obj["input_fingerprint"] = row["new"]
    return json.dumps(obj,ensure_ascii=False,separators=(",",":"))


def generate(base, target, seed=SEED, axis="e2e"):
    if axis not in ("gold", "e2e"):
        raise ValueError(axis)
    if target<=0:
        raise ValueError("Positive population required")
    rng = random.Random(seed)
    prefix = f"phase6-v3-{target}-{seed}"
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
        days = rng.randint(0,2)
        row = clone(events.row(idx,named=True),days)
        eid = str(uuid5(NAMESPACE_URL,f"{prefix}-{i}"))
        mapping = add(members[row["event_id"]],f"linked-{i}",eid,days)
        row.update(event_id=eid, anchor_article_key=mapping[row["anchor_article_key"]],
                   aggregation_evidence=rewrite_evidence(row["aggregation_evidence"],mapping,days))
        event_rows.append(row)
    n_review = round(target*reviews.height/events.height)
    for i,key in enumerate(balanced(sorted(reviews["article_key"]),n_review,rng)):
        add([key],f"pending-{i}",None,rng.randint(0,2))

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
            elif name=="extraction_payload":
                expr = pl.struct("old","new","days",name).map_elements(
                    clone_payload,return_dtype=pl.String)
            elif name in ("input_fingerprint","config_fingerprint","model_fingerprint"):
                expr = pl.when(pl.col(name).is_not_null()).then(pl.col("new"))
            else:
                expr = pl.col(name)
            exprs.append(expr.alias(name))
        return joined.select(exprs)

    # Sample complete Silver background cycles. The partial cycle is a seeded permutation.
    bg = base["catalog"].filter(pl.col("is_duplicate") | (pl.col("accident_label")!="accident"))
    n = round(bg.height*target/events.height) if axis=="e2e" else bg.height
    parts = []
    while n:
        part = bg if n>=bg.height else bg.sample(n=n,seed=seed,shuffle=True)
        part = part.with_columns(article_key=pl.lit(f"{len(parts):08x}")+pl.col("article_key"))
        parts.append(part)
        n -= part.height
    return dict(events=pl.DataFrame(event_rows,schema=events.schema).sort("event_id"),
                articles=expand(articles).sort("article_key"),links=expand(links).sort("article_key"),
                reviews=expand(reviews).sort("article_key"),extracted=expand(base["extracted"]).sort("article_key"),
                catalog=pl.concat([*parts,expand(base["catalog"])],rechunk=False))
