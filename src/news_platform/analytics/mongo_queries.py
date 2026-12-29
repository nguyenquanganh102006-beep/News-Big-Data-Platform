"""Execute the shared dashboard plans against the original Gold collections."""

from datetime import datetime
import json

from news_platform.analytics.engines.queries import normalize, SEVERITY
from news_platform.analytics.layers import LOCATION
from news_platform.analytics.identity import key


def date_value(field):
    # Existing Gold business dates are ISO-8601 strings. Fixtures may use BSON dates.
    return {"$convert": {"input": "$" + field, "to": "date", "onError": None, "onNull": None}}


def bucket(field):
    _, axis, *grain = field.split("_")
    zone = "Asia/Ho_Chi_Minh" if axis == "local" else "UTC"
    stamp = date_value("incident_date" if axis == "incident" else "first_published_at")
    if grain:
        spec = dict(date=stamp, unit=grain[0], timezone=zone)
        if grain[0] == "week":
            spec["startOfWeek"] = "Monday"
        stamp = {"$dateTrunc": spec}
    return {"$dateToString": {"date": stamp, "timezone": zone, "format": "%Y-%m-%d"}}


def derived(fields):
    """Compute only the row-local expressions needed by this plan."""
    d, i = "$p_d", "$p_i"
    missing = lambda x: {"$eq": [x, None]}
    positive = lambda x: {"$gt": [x, 0]}
    zero = lambda x: {"$eq": [x, 0]}
    absent = {"$or": [missing(d), missing(i)]}
    expressions = {
        "p_known": {"$cond": [{"$and": [missing(d), missing(i)]}, 0, 1]},
        "p_missing": absent,
        "p_positive": {"$or": [positive(d), positive(i)]},
        "p_publisher": {"$cond": [{"$eq": ["$country_method", "publisher_default"]}, 1, 0]},
        "p_no_date": {"$eq": [{"$trim": {"input": {"$ifNull": ["$incident_date", ""]}}}, ""]},
        "p_location": {
            "$cond": [
                {
                    "$or": [
                        {"$ne": [{"$trim": {"input": {"$ifNull": ["$" + k, ""]}}}, ""]}
                        for k in LOCATION + ["location_full"]
                    ]
                },
                1,
                0,
            ]
        },
        "p_severity": {
            "$switch": {
                "branches": [
                    {"case": test, "then": label}
                    for test, label in zip(
                        [
                            positive(d),
                            {"$and": [zero(d), positive(i)]},
                            positive(i),
                            {"$and": [zero(d), zero(i)]},
                        ],
                        SEVERITY,
                    )
                ],
                "default": SEVERITY[-1],
            }
        },
        "p_month": {
            "$dateToString": {
                "format": "%Y-%m",
                "date": date_value("pub_date"),
                "onNull": "unknown",
            }
        },
    }
    if fields.intersection({"p_d", "p_i", "p_known", "p_missing", "p_positive", "p_severity"}):
        yield {
            "$set": {
                alias: {"$cond": [{"$gte": [name, 0]}, name, None]}
                for alias, name in (("p_d", "$total_fatalities"), ("p_i", "$total_injuries"))
            }
        }
    values = {field: expressions[field] for field in fields if field in expressions}
    for field in fields:
        if field.startswith(("p_local", "p_utc", "p_incident")):
            values[field] = bucket(field)
    if values:
        yield {"$set": values}


def join(name, local, foreign, fields, alias="_rows"):
    return {
        "$lookup": {
            "from": name,
            "localField": local,
            "foreignField": foreign,
            "pipeline": [{"$project": dict.fromkeys(fields, 1)}],
            "as": alias,
        }
    }


def conditions(engine, table, tests):
    for field, op, value in tests:
        if field in ("p_text", "p_fold", "p_vehicle"):
            # Preserve Vietnamese Unicode normalization and exact JSON vehicle tokens.
            # These legacy string encodings cannot be folded correctly with $toLower.
            if field == "p_vehicle":
                token = bytes.fromhex(value.strip("|")).decode() if op == "contains" else None

                def matches(row):
                    items = row.get("vehicles_involved") or []
                    if isinstance(items, str):
                        items = json.loads(items) or []
                    items = [v for v in items if v is not None]
                    return not items if token is None else token in items

                columns = {"vehicles_involved": 1}
            else:

                def matches(row):
                    text = (row.get("title") or "") + " " + (row.get("description") or "")
                    return value in normalize(text, field == "p_fold")

                columns = {"title": 1, "description": 1}
            rows = engine.collection(table).find({}, columns, session=engine.session)
            yield {"_id": {"$in": [row["_id"] for row in rows if matches(row)]}}
        else:
            operator = {"=": "$eq", "!=": "$ne", ">=": "$gte", "<": "$lt"}[op]
            if isinstance(value, datetime):
                yield {"$expr": {operator: [date_value(field), value]}}
            else:
                yield {"_id" if field == key(table) else field: {operator: value}}


def scan(engine, table, tests, fields):
    fields = set(fields) | {test[0] for test in tests}
    simple = [
        t for t in tests if not t[0].startswith("p_") or t[0] in ("p_text", "p_fold", "p_vehicle")
    ]
    if simple:
        yield {"$match": {"$and": list(conditions(engine, table, simple))}}
    if key(table) in fields:
        yield {"$set": {key(table): "$_id"}}
    if "p_member" in fields:
        yield join(engine.collection_name("links"), "_id", "_id", ["event_id"])
        yield {"$set": {"p_member": {"$first": "$_rows.event_id"}}}
    if "p_source" in fields:
        yield join(engine.collection_name("articles"), "_id", "_id", ["source"])
        yield {"$set": {"p_source": {"$first": "$_rows.source"}}}
    if "p_flag" in fields:
        yield join(engine.collection_name("extracted"), "_id", "_id", ["review_reasons"])
        yield {
            "$set": {
                "p_flag": {
                    "$not": [
                        {
                            "$in": [
                                {"$ifNull": [{"$first": "$_rows.review_reasons"}, None]},
                                [None, [], "[]", ""],
                            ]
                        }
                    ]
                }
            }
        }
    yield from derived(fields)
    extra = [t for t in tests if t not in simple]
    if extra:
        yield {"$match": {"$and": list(conditions(engine, table, extra))}}


def run(engine, snap, plan):
    measures = plan.measures or {}
    fields = set(plan.fields) | {k for k, _ in plan.order} | {k for _, k in measures.values() if k}
    if plan.semi:
        fields.add(plan.semi[0])
    pipe = list(scan(engine, plan.table, plan.filters, fields))
    if plan.semi:
        left, other, right, tests = plan.semi
        # Link documents are authoritative. Article documents have no denormalized event ID.
        if other == "articles" and right == "p_member":
            pipe.append(
                join(engine.collection_name("links"), left, "event_id", ["_id"], "_members")
            )
            left = "_members._id"
        pipe.extend(
            [
                {
                    "$lookup": {
                        "from": engine.collection_name(other),
                        "localField": left,
                        "foreignField": "_id",
                        "pipeline": [
                            *scan(engine, other, tests, ()),
                            {"$limit": 1},
                            {"$project": {"_id": 1}},
                        ],
                        "as": "_matches",
                    }
                },
                {"$match": {"_matches.0": {"$exists": True}}},
            ]
        )
    if measures:
        group = {"_id": {k: {"$ifNull": ["$" + k, None]} for k in plan.fields} or None}
        output = {"_id": 0, **{k: "$_id." + k for k in plan.fields}}
        for alias, (op, column) in measures.items():
            if op == "distinct":
                group[alias] = {"$addToSet": "$" + column}
                output[alias] = {"$size": {"$setDifference": ["$" + alias, [None]]}}
            else:
                value = "$" + column if column else 1
                if op == "count" and column:
                    value = {"$cond": [{"$eq": [{"$ifNull": [value, None]}, None]}, 0, 1]}
                group[alias] = {"$sum": value}
                output[alias] = 1
        pipe.extend([{"$group": group}, {"$project": output}])
    if plan.order:
        order = {}
        for field, descending in plan.order:
            if not descending and field != "event_id":
                pipe.append({"$set": {"_null": {"$eq": [{"$ifNull": ["$" + field, None]}, None]}}})
                order["_null"] = 1
            order[field] = -1 if descending else 1
        pipe.append({"$sort": order})
    if plan.page:
        offset, limit = plan.page
        if offset:
            pipe.append({"$skip": offset})
        pipe.append({"$limit": limit})
    if not measures:
        pipe.append(
            {"$project": {"_id": 0, **{k: {"$ifNull": ["$" + k, None]} for k in plan.fields}}}
        )
    rows = list(
        engine.collection(plan.table).aggregate(pipe, allowDiskUse=True, session=engine.session)
    )
    if not measures:
        # Detail contracts use JSON text even when a writer supplied a BSON
        # object or array. Keep the existing shape for Phase 6 detail parsing.
        for row in rows:
            for field, value in row.items():
                if isinstance(value, (list, dict)):
                    row[field] = json.dumps(value, ensure_ascii=False)
    if not rows and measures and not plan.fields:
        return [dict.fromkeys(measures, 0)]
    return rows
