"""Normalize native grouped rows without consulting frozen results or reference code."""

from collections import Counter, defaultdict
from datetime import date, timedelta
from functools import lru_cache
from math import floor
import unicodedata
import json

import geonamescache
import polars as pl

NATIVE = frozenset(
    """
AQ1.A1 AQ1.A2 AQ1.A3 AQ1.A4 AQ1.E2 AQ1.E4 AQ2.B1 AQ2.B2 AQ3.C1
AQ4.cross AQ4.G2 AQ5.F1 AQ5.F3 AQ6.H1 AQ7.G3
""".split()
)
METRICS = ("total_fatalities", "total_injuries")
LABELS = ("accident", "not_accident", "uncertain")
SEVERITY = (
    "Có tử vong",
    "Bị thương, không tử vong",
    "Bị thương, tử vong chưa rõ",
    "Xác nhận cả hai bằng 0",
    "Chưa đủ thông tin",
)
TERMS = (
    ("tai nạn", False, 0),
    ("TAI NẠN", False, 0),
    ("tai nan", True, 0),
    ("crash", False, 0),
    ("CRASH", False, 10),
    ("zzzzzz00000", False, 0),
)


def normalize(s, fold):
    text = unicodedata.normalize("NFC", s or "").casefold()
    if not fold:
        return text
    return "".join(
        c
        for c in unicodedata.normalize("NFKD", text.replace("đ", "d"))
        if not unicodedata.combining(c)
    )


def project_events(e):
    """Row-local derived columns, charged to ingestion and every affected revision."""
    from news_platform.analytics.time_kpi import BUCKETS
    from news_platform.analytics.layers import LOCATION

    d, i = (pl.when(pl.col(k) >= 0).then(pl.col(k)).otherwise(None) for k in METRICS)
    extra = [
        d.alias("p_d"),
        i.alias("p_i"),
        (pl.col("incident_date").cast(pl.String).fill_null("").str.strip_chars() == "").alias(
            "p_no_date"
        ),
        (d.is_not_null() | i.is_not_null()).cast(pl.Int64).alias("p_known"),
        (d.is_null() | i.is_null()).alias("p_missing"),
        ((d > 0) | (i > 0)).fill_null(False).alias("p_positive"),
        (pl.col("country_method") == "publisher_default")
        .fill_null(False)
        .cast(pl.Int64)
        .alias("p_publisher"),
        pl.when(d > 0)
        .then(pl.lit(SEVERITY[0]))
        .when((i > 0) & (d == 0))
        .then(pl.lit(SEVERITY[1]))
        .when(i > 0)
        .then(pl.lit(SEVERITY[2]))
        .when((d == 0) & (i == 0))
        .then(pl.lit(SEVERITY[3]))
        .otherwise(pl.lit(SEVERITY[4]))
        .alias("p_severity"),
    ]
    for label, tz in (("p_utc", "UTC"), ("p_local", "Asia/Ho_Chi_Minh"), ("p_incident", None)):
        dt = (
            pl.col("first_published_at").dt.convert_time_zone(tz).dt.date()
            if tz
            else pl.col("incident_date").cast(pl.String).str.to_date("%Y-%m-%d", strict=False)
        )
        extra.append(dt.cast(pl.String).alias(label))
        for grain, step in BUCKETS.items():
            if grain != "day":
                extra.append(dt.dt.truncate(step).cast(pl.String).alias(label + "_" + grain))
    if "vehicles_involved" in e.columns:

        def tokens(value):
            return "".join(
                "|" + v.encode().hex() + "|" for v in (json.loads(value) or []) if v is not None
            )

        extra.append(
            pl.col("vehicles_involved")
            .fill_null("[]")
            .map_elements(tokens, return_dtype=pl.String)
            .alias("p_vehicle")
        )
    loc = LOCATION + ["location_full"]
    if set(loc) <= set(e.columns):
        extra.append(
            pl.any_horizontal([pl.col(k).fill_null("").str.strip_chars() != "" for k in loc])
            .cast(pl.Int64)
            .alias("p_location")
        )
    return e.with_columns(extra)


def projections(frames):
    """Charge search keys, dates and denormalized joins to load/refresh."""
    e, a, links = (frames[n] for n in ("events", "articles", "links"))
    if (
        e["event_id"].null_count()
        or e["event_id"].n_unique() != len(e)
        or a["article_key"].n_unique() != len(a)
        or links["article_key"].n_unique() != len(links)
    ):
        raise ValueError("Ambiguous identity")
    member = links.select("article_key", pl.col("event_id").alias("p_member"))
    flag = frames["extracted"].select(
        "article_key", pl.col("review_reasons").list.len().fill_null(0).gt(0).alias("p_flag")
    )
    text = pl.concat_str(
        pl.col("title").fill_null(""), pl.col("description").fill_null(""), separator=" "
    )
    return {
        **frames,
        "events": project_events(e),
        "articles": a.join(member, on="article_key", how="left", validate="1:1")
        .join(flag, on="article_key", how="left", validate="1:1")
        .with_columns(
            text.map_elements(lambda x: normalize(x, False), return_dtype=pl.String).alias(
                "p_text"
            ),
            text.map_elements(lambda x: normalize(x, True), return_dtype=pl.String).alias("p_fold"),
        ),
        "catalog": frames["catalog"]
        .join(member, on="article_key", how="left", validate="1:1")
        .with_columns(
            pl.col("pub_date")
            .dt.convert_time_zone("UTC")
            .dt.strftime("%Y-%m")
            .fill_null("unknown")
            .alias("p_month")
        ),
        "links": links.join(
            a.select("article_key", pl.col("source").alias("p_source")),
            on="article_key",
            how="left",
            validate="1:1",
        ),
    }


def pct(values, q):
    if not values:
        return None
    i = (len(values) - 1) * q
    lo = floor(i)
    return float(values[lo] + (i - lo) * (values[min(lo + 1, len(values) - 1)] - values[lo]))


def casualties(group, qid):
    out = []
    for index, metric in enumerate(METRICS):
        if qid not in ("AQ1.E4", f"AQ1.A{index + 2}"):
            continue
        bins = {k: n for k, n in group("events", [metric])}
        values = sorted(k for k, n in bins.items() if k is not None and k >= 0 for _ in range(n))
        known, total = len(values), sum(bins.values())
        high = 2.5 * pct(values, 0.75) - 1.5 * pct(values, 0.25) if known else None
        summary = dict(
            metric=metric,
            known=known,
            missing=bins.get(None, 0),
            invalid=total - known - bins.get(None, 0),
            zero=bins.get(0, 0),
            maximum=max(values, default=None),
            total=sum(values) if known else None,
            coverage=known / total if total else None,
            upper_fence=high,
            above_fence=sum(v > high for v in values),
        )
        if qid == "AQ1.E4":
            out.extend(
                dict(
                    summary,
                    mean=sum(values) / known,
                    median=pct(values, 0.5),
                    p95=pct(values, 0.95),
                    amount=k,
                    events=n,
                )
                for k, n in Counter(values).items()
            )
        else:
            out.append(summary)
    return out


def severity(f, i):
    if (f or 0) > 0:
        return SEVERITY[0]
    if (i or 0) > 0:
        return SEVERITY[1 if f == 0 else 2]
    return SEVERITY[3 if f == 0 and i == 0 else 4]


def buckets(value):
    d = date.fromisoformat(value)
    return (
        ("day", d),
        ("week", d - timedelta(days=d.weekday())),
        ("month", d.replace(day=1)),
        ("quarter", date(d.year, 3 * ((d.month - 1) // 3) + 1, 1)),
        ("year", date(d.year, 1, 1)),
    )


def temporal(group, day, qid):
    out = []
    for axis, key in (("reported", day), ("occurred", "incident_date")):
        bins = defaultdict(Counter)
        for stamp, f, i, n in group("events", [key, *METRICS]):
            if not stamp:
                continue
            try:
                steps = buckets(stamp)
            except ValueError:
                continue
            for step in steps:
                acc = bins[step]
                acc["events"] += n
                if max(f if f is not None else -1, i if i is not None else -1) >= 0:
                    acc["known_any"] += n
                for metric, value in zip(METRICS, (f, i)):
                    if value is not None and value >= 0:
                        acc[metric] += value * n
                        acc[metric + "_known"] += n
        for (grain, d), acc in sorted(bins.items()):
            n = acc["events"]
            row = dict(axis=axis, grain=grain, start=d.isoformat(), events=n)
            if qid == "AQ2.B2":
                row.update(known_any=acc["known_any"], coverage_any=acc["known_any"] / n)
                for metric in METRICS:
                    row[metric] = acc.get(metric)
                    row[metric + "_known"] = acc[metric + "_known"]
                    row[metric + "_coverage"] = acc[metric + "_known"] / n
            out.append(row)
    return out


@lru_cache
def countries():
    data = geonamescache.GeonamesCache().get_countries()
    codes = {
        normalize(a, True): c["iso3"] for k, c in data.items() for a in (k, c["iso3"], c["name"])
    }
    codes.update({"viet nam": "VNM", "uk": "GBR", "usa": "USA"})
    return codes, {r["iso3"]: r["name"] for r in data.values()}


def geography(group):
    codes, names = countries()
    origins = {
        "text_context": "text",
        "gazetteer_context": "inferred",
        "publisher_default": "publisher",
        "article_dateline": "dateline",
    }
    result = defaultdict(Counter)
    result["Unknown"]
    for country, method, n in group("events", ["country", "country_method"]):
        key = " ".join(normalize(country, True).split())
        iso = codes.get(key, key or "Unknown")
        origin = origins.get(method, "unclassified") if iso != "Unknown" else "unclassified"
        result[iso][origin] += n
    rows = [
        dict(
            iso=iso,
            country=names.get(iso, iso),
            events=sum(hist.values()),
            **{k: hist[k] for k in (*origins.values(), "unclassified")},
        )
        for iso, hist in result.items()
    ]
    return sorted(rows, key=lambda r: (-r["events"], r["iso"]))


def label_histogram(group, source_only):
    counts = defaultdict(Counter)
    sources = {}
    for src, lang, month, tag, dup, n in group(
        "catalog", ["source", "language", "p_month", "accident_label", "is_duplicate"]
    ):
        if dup:
            continue
        keys = [
            ("source", src, None, None),
            ("month", None, None, month),
            ("language", None, lang, None),
            ("source+language", src, lang, None),
        ]
        if source_only:
            keys = [("", src, None, "all"), ("", src, None, month)]
        for key in keys:
            counts[key][tag] += n
    if source_only:
        for src, month, member, dup, _ in group(
            "catalog", ["source", "p_month", "p_member", "is_duplicate"]
        ):
            if member and not dup:
                for period in (month, "all"):
                    sources.setdefault((src, period), set()).add(member)
    rows = []
    for (dim, src, lang, month), acc in sorted(counts.items(), key=lambda x: str(x[0])):
        n = sum(acc.values())
        if source_only:
            rows.append(
                dict(
                    source=src,
                    month=month,
                    articles=n,
                    accident=acc["accident"],
                    accident_rate=acc["accident"] / n,
                    events=len(sources.get((src, month), ())),
                )
            )
        else:
            rows.append(
                dict(
                    dimension=dim,
                    source=src,
                    month=month,
                    language=lang,
                    articles=n,
                    **{k: acc[k] for k in LABELS},
                    **{k + "_rate": acc[k] / n for k in LABELS},
                )
            )
    return rows


def matching(group):
    labels = Counter()
    for duplicate, tag, n in group("catalog", ["is_duplicate", "accident_label"]):
        if not duplicate:
            labels[tag] += n
    flags = dict(group("articles", ["p_flag"]))
    decisions = dict(group("links", ["decision"]))
    pending = dict(group("reviews", ["status"])).get("pending", 0)
    n = sum(flags.values())
    stats = [
        ("classification", "uncertain", labels["uncertain"], sum(labels.values())),
        ("extraction", "review_reasons", flags.get(True, 0), n),
        ("matching", "eligible", n, n),
        ("matching", "linked", sum(decisions.values()), n),
        ("matching", "new_event", decisions.get("new_event", 0), n),
        ("matching", "matched", decisions.get("matched", 0), n),
        ("matching", "pending", pending, n),
    ]
    return [
        dict(stage=s, group=k, articles=x, population=m, share=x / m if m else None)
        for s, k, x, m in stats
    ]


def execute(group, qid, params):
    if qid not in NATIVE:
        raise NotImplementedError(qid)
    if qid == "AQ1.A1":
        return [{"events": group("events", [])[0][0]}]
    if qid in {"AQ1.A2", "AQ1.A3", "AQ1.E4"}:
        return casualties(group, qid)
    if qid in {"AQ1.A4", "AQ1.E2"}:
        counts = Counter()
        labels = SEVERITY if qid == "AQ1.E2" else ("Có thương vong", *SEVERITY[3:])
        for f, i, n in group("events", list(METRICS)):
            name = severity(f, i)
            counts["Có thương vong" if qid == "AQ1.A4" and name in SEVERITY[:3] else name] += n
        total = sum(counts.values())
        return [
            dict(group=k, events=counts[k], share=counts[k] / total if total else None)
            for k in labels
        ]
    if qid in ("AQ2.B1", "AQ2.B2", "AQ4.cross"):
        tz = params.get("timezone", "UTC")
        day = {"UTC": "p_utc", "Asia/Ho_Chi_Minh": "p_local"}.get(tz)
        if not day:
            raise NotImplementedError(tz)
        if qid != "AQ4.cross":
            return temporal(group, day, qid)
        counts = Counter()
        for stamp, country, f, i, n in group("events", [day, "country", *METRICS]):
            counts[(stamp[:7] if stamp else None, country, severity(f, i))] += n
        return [
            dict(month=m, country=c, severity=s, events=n)
            for (m, c, s), n in sorted(counts.items(), key=lambda item: str(item[0]))
        ]
    if qid == "AQ3.C1":
        return geography(group)
    if qid in ("AQ4.G2", "AQ5.F1"):
        return label_histogram(group, qid == "AQ5.F1")
    if qid == "AQ5.F3":
        linked = Counter()
        sources = Counter()
        for event, source, n in group("links", ["event_id", "p_source"]):
            linked[event] += n
            sources[event] += int(source is not None)
        amounts = sorted(linked.values())
        bins = Counter((n, sources[k]) for k, n in linked.items())
        single = amounts.count(1)
        return [
            dict(
                actual=n,
                sources=s,
                events=v,
                maximum=max(amounts),
                mean=sum(amounts) / len(amounts),
                median=pct(amounts, 0.5),
                p95=pct(amounts, 0.95),
                single=single,
                multiple=len(amounts) - single,
            )
            for (n, s), v in sorted(bins.items())
        ]
    if qid == "AQ6.H1":
        rows = []
        terms = TERMS
        if "term" in params:
            terms = [(params["term"], params.get("fold", False), params.get("offset", 0))]
        for term, fold, offset in terms:
            limit = params.get("limit", 10)
            pred = ("p_fold" if fold else "p_text", normalize(term, fold))
            matches = group("articles", ["article_key", "p_member"], pred)
            ids = sorted(k for k, _, _ in matches)
            events = sorted({eid for _, eid, _ in matches if eid})
            rows.append(
                dict(
                    term=term,
                    fold=fold,
                    offset=offset,
                    limit=limit,
                    articles=len(ids),
                    events=len(events),
                    article_page=ids[offset : offset + limit],
                    event_page=events[offset : offset + limit],
                )
            )
        return rows
    return matching(group)
