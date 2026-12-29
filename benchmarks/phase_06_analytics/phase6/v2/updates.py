"""A controlled Gold write trace. Never mutate the published snapshot."""
from collections import Counter
from datetime import timedelta
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
from uuid import uuid5, NAMESPACE_URL

import polars as pl

from phase6.inventory import digest, encode
from phase6.reference import detail
from phase6.time_kpi import totals


def _business_aggregate():
    # Load the standalone production module without importing the matching stack.
    source = Path(__file__).resolve().parents[2]/"src/events/aggregation.py"
    spec = spec_from_file_location("a2_aggregation",source)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.aggregate_members


aggregate_members = _business_aggregate()
ACTIONS = ("insert_event","add_article","correct_casualties","correct_location",
           "correct_occurrence","merge","split","remove_article","delete_event",
           "late_arrival","replay","promote_canonical")
EXTRA_ID = str(uuid5(NAMESPACE_URL,"phase6:aq8:v2"))
KEYS = [digest(["phase6:aq8:v2",i]) for i in range(3)]


def target_event(events):
    row = (events.filter((pl.col("article_count")==1) & pl.col("first_published_at").is_not_null())
           .sort("event_id"))
    if not row.height:
        raise ValueError("AQ8 expects at least one dated singleton")
    return row.row(0,named=True)


def _summary(event, anchor, members, updated):
    decoded = [dict(a,flags=json.loads(a["flags"] or "[]"),vehicles=json.loads(a["vehicles"] or "[]"))
               for a in members]
    fields = aggregate_members(decoded)
    country = next((v.get("country_method") for v in fields["evidence"]["country"]
                    if v["selected"]),None)
    values = {k:fields[k] for k in ("first_published_at","last_published_at","location_full",
              "country","province","district","ward","region","city","road","incident_date")}
    return dict(event, **values, country_method=country, anchor_article_key=anchor["article_key"],
                anchor_published_at=anchor["published_at"],article_count=len(members),
                vehicles_involved=encode(fields["vehicles"]),aggregation_evidence=encode(fields["evidence"]),
                review_reasons=encode(fields["reasons"]),total_fatalities=fields["fatalities"],
                total_injuries=fields["injuries"],languages=" | ".join(sorted({a["language"] for a in members
                                                                          if a["language"]})),
                updated_at=updated)


def _append(frame, rows):
    if not rows:
        return frame
    return frame.vstack(pl.from_dicts(rows,schema=frame.schema))


def transitions(frames):
    """Yield (action, frames) on the Gold serving view. Replay has identical bytes."""
    e,a,l = (frames[k] for k in ("events","articles","links"))
    base = target_event(e)
    target = base["event_id"]
    key = base["anchor_article_key"]
    original = a.filter(article_key=key).row(0,named=True)
    if EXTRA_ID in e["event_id"] or set(KEYS).intersection(a["article_key"]):
        raise ValueError("AQ8 fixture already present")
    start = base["first_published_at"]
    clock = e["updated_at"].max() or start
    x,y,late = KEYS
    state = {}
    groups = {}
    phase = "canonical"
    for version,action in enumerate(ACTIONS,1):
        stamp = clock+timedelta(seconds=version)
        if action=="replay":
            stamp -= timedelta(seconds=1)

        def publish(article_key,hours):
            article = dict(article_key=article_key,source="aq8-fixture",title="AQ8 scenario",
                url="https://example.invalid/"+article_key,published_at=start+timedelta(hours=hours),
                ingested_at=stamp,language="vi",vehicles="[]",flags="[]",country="Vietnam",
                country_method="text_context",province="Hà Nội",incident_date=start.date().isoformat(),
                fatalities=1,injuries=None)
            state[article_key] = article

        if action=="insert_event":
            publish(x,1)
            groups[x] = EXTRA_ID
        elif action=="add_article":
            publish(y,2)
            groups[y] = EXTRA_ID
        elif action=="correct_casualties":
            state[y].update(fatalities=3,injuries=0)
        elif action=="correct_location":
            state[y].update(province="Đà Nẵng")
        elif action=="correct_occurrence":
            state[y].update(incident_date=(start.date()-timedelta(days=1)).isoformat())
        elif action=="merge":
            groups.update({x:target,y:target})
        elif action=="split":
            groups.update({x:EXTRA_ID,y:EXTRA_ID})
        elif action=="remove_article":
            del groups[y],state[y]
        elif action=="delete_event":
            del groups[x],state[x]
        elif action in ("late_arrival","replay"):
            phase = "provisional"
            publish(late,-24)
            groups[late] = target
        elif action=="promote_canonical":
            phase = "canonical"
            state[late].update(injuries=2)
        articles, links = [],[]
        for aid,article in state.items():
            payload = dict(article,vehicles=[],review_reasons=[],verified=False,projection=phase)
            articles.append(dict(article,input_fingerprint=digest(payload),extraction_payload=encode(payload)))
            links.append(dict(event_id=groups[aid],article_key=aid,assigned_at=article["ingested_at"],
                              decision="new_event" if aid==x and groups[aid]==EXTRA_ID else "matched",
                              score_details="{}",match_version="aq8-"+phase))

        events = e
        if target in groups.values():
            summary = _summary(base,original,[original]+articles,stamp)
            events = _append(e.filter(pl.col("event_id")!=target),[summary])
        elif groups:
            extra = dict(event_id=EXTRA_ID,aggregation_version=base["aggregation_version"],
                         created_at=state[x]["ingested_at"])
            events = _append(e,[_summary(extra,state[x],articles,stamp)])
        yield action,dict(frames,events=events,articles=_append(a,articles),links=_append(l,links))


def summarize(frames):
    """Hash the complete grouped results and all affected details in deterministic order."""
    e,a,l = (frames[k] for k in ("events","articles","links"))
    pairs = sorted(l.select("event_id","article_key").iter_rows())
    owners = Counter(event for event,_ in pairs)
    if (e["event_id"].n_unique()!=len(e) or a["article_key"].n_unique()!=len(a)
            or l["article_key"].n_unique()!=len(l)
            or owners!=dict(e.select("event_id","article_count").iter_rows())
            or not set(l["article_key"]).issubset(a["article_key"])):
        raise ValueError("Inconsistent AQ8 membership")
    def grouped(*keys):
        rows = e.group_by(*keys).agg(pl.len().alias("events")).sort(*keys).rows()
        return digest(rows)
    sources = a.select("source","article_key").join(l.select("article_key","event_id"),on="article_key")
    stats = sources.group_by("source").agg(pl.len().alias("articles"),
                pl.col("event_id").n_unique().alias("events")).sort("source").rows()
    changed = set(l.filter(pl.col("article_key").is_in(KEYS))["event_id"])
    if not changed:
        changed.add(target_event(e)["event_id"])
    details = []
    for eid in sorted(changed):
        details.append(detail(e,a,l,eid))
    return dict(**totals(e),articles=len(a),members=len(l),membership=digest(pairs),by_source=digest(stats),
                by_location=grouped("country","region","province","city"),by_date=grouped("incident_date"),
                by_first_publication=digest(sorted(Counter(
                    str(v) for v in e["first_published_at"].dt.date()).items())),
                details=digest(details),projection=digest(sorted(l.filter(
                    pl.col("article_key").is_in(KEYS)).select("article_key","match_version").rows())))
