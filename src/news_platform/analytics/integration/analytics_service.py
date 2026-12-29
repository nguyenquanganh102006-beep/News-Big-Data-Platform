"""Pinned read-only preview. No calls into the production scheduler or Gold writer."""

from collections import Counter
from datetime import date, datetime
import json
import polars as pl

from news_platform.analytics import layers, reference, time_kpi
from news_platform.analytics.calendar import compare, time_series, visible, utc, DASHBOARD_TZ
from .contracts import Reader, Request, ROUTES


def _json(value):
    def serialize(v):
        if isinstance(v, datetime):
            return utc(v).isoformat()
        if isinstance(v, date):
            return v.isoformat()
        raise TypeError(type(v))

    return json.loads(json.dumps(value, default=serialize, allow_nan=False))


def _filter(events, articles, links, q):
    test = pl.lit(True)
    day = (
        pl.col("first_published_at").dt.convert_time_zone(q.timezone).dt.date()
        if q.axis == "reported"
        else pl.col("incident_date").str.to_date("%Y-%m-%d", strict=False)
    )
    if q.start:
        test &= day >= date.fromisoformat(q.start)
    if q.end:
        test &= day < date.fromisoformat(q.end)
    for key in ("country", "province", "region", "city"):
        value = getattr(q, key)
        if value is not None:
            test &= pl.col(key) == value
    d, i = pl.col("total_fatalities"), pl.col("total_injuries")
    if q.fatal_min is not None:
        test &= d >= q.fatal_min
    if q.injury_min is not None:
        test &= i >= q.injury_min
    if q.casualty == "missing":
        test &= d.is_null() | i.is_null()
    elif q.casualty == "confirmed_zero":
        test &= (d == 0) & (i == 0)
    elif q.casualty == "positive":
        test &= (d > 0) | (i > 0)
    if q.vehicle is not None:
        test &= (
            pl.col("vehicles_involved").str.json_decode(pl.List(pl.String)).list.contains(q.vehicle)
        )
    matching = articles
    for key in ("source", "language"):
        if getattr(q, key) is not None:
            matching = matching.filter(pl.col(key) == getattr(q, key))
    if q.term:
        needle = reference.normalize(q.term, q.fold)
        text = pl.concat_str(
            pl.col("title").fill_null(""), pl.col("description").fill_null(""), separator=" "
        )
        matching = matching.filter(
            text.map_elements(
                lambda s: needle in reference.normalize(s, q.fold), return_dtype=pl.Boolean
            )
        )
    if q.term or q.source or q.language:
        ids = links.join(matching.select("article_key"), on="article_key", how="semi")["event_id"]
        test &= pl.col("event_id").is_in(ids.unique().to_list())
    return events.filter(test), matching


def _envelope(rows, unit, dataset, mark, generation, known, total, semantics, limits):
    warnings = list(limits)
    if not total:
        warnings.append("Không có bản ghi đủ điều kiện cho bộ lọc.")
    elif known < total:
        warnings.append(f"Thiếu thông tin ở {total - known}/{total} bản ghi.")
    return _json(
        dict(
            result=rows,
            unit=unit,
            dataset_version=dataset,
            watermark=mark,
            generation=generation,
            coverage=known / total if total else None,
            known_records=known,
            total_records=total,
            missing_records=total - known,
            data_semantics=semantics,
            limitations=warnings,
        )
    )


class AnalyticsService:
    """In-process review only. Bind a verified manifest to the generation loaded by the host."""

    def __init__(self, engine: Reader, metadata):
        if (
            metadata.get("synthetic") is not False
            or metadata.get("estimated", False)
            or metadata.get("size") != "S"
            or metadata.get("synthetic_event_fraction") != 0
        ):
            raise ValueError("Preview only accepts verified real S")
        self.engine = engine
        self.metadata = dict(metadata)
        with engine.pin() as snap:
            self.key = snap.key
            if utc(engine.get_watermark()) != utc(metadata["watermark"]):
                raise ValueError("Snapshot and dataset timestamps differ")

    def get(self, path, **params):
        q = Request(**params)
        name = path.removeprefix("/analytics/")
        detail = path.startswith("/events/") and path != "/events/search"
        if (
            path != "/events/search"
            and not detail
            and (name not in ROUTES or not path.startswith("/analytics/"))
        ):
            raise KeyError(path)
        if detail and (not path[8:] or "/" in path[8:]):
            raise KeyError(path)
        with self.engine.pin() as snap:
            if snap.key != self.key:
                raise RuntimeError("Rebind the verified manifest for this generation")
            mark = utc(self.engine.get_watermark())
            if mark != utc(self.metadata["watermark"]):
                raise RuntimeError("Watermark changed")
            dataset = self.metadata["id"]
            execute = getattr(self.engine, "execute_query", None)
            if name in ("pipeline", "crawl"):
                if params:
                    raise ValueError("System counts cover whole cohorts only")
                if name == "crawl":
                    raise KeyError(path)  # Handled by the HDFS inventory endpoint.
                if execute:
                    result = execute("Qpipeline", {})[0]
                else:
                    read = self.engine.read_table
                    y = read("catalog")
                    kept = y.filter(~pl.col("is_duplicate"))
                    result = dict(
                        silver=len(y),
                        duplicates=len(y) - len(kept),
                        retained=len(kept),
                        labels=Counter(kept["accident_label"]),
                        linked=len(read("links")),
                        pending=len(read("reviews")),
                        events=len(read("events")),
                    )
                n = result["retained"]
                return _envelope(
                    result,
                    "article",
                    dataset,
                    mark,
                    self.key,
                    n - result["labels"].get("uncertain", 0),
                    n,
                    "Silver labels after deduplication and canonical Gold counts",
                    ["Không tính tỷ lệ loại từ Bronze độc lập."],
                )
            if name == "comparison" and (q.start or q.end or q.axis != "reported"):
                raise ValueError("A5 uses watermark-relative publication windows")
            if execute and q.timezone in ("UTC", DASHBOARD_TZ):
                return self._native(path, name, q, params, mark, detail)
            # Legacy readers and non-indexed civil time zones use the reference route.
            read = self.engine.read_table
            e = visible(read("events"), mark)
            a, l = read("articles"), read("links")
            events, matches = _filter(e, a, l, q)
            n = len(events)
            eligible = n
            limits = ["Chỉ các vụ đã ghép. Độ phủ bài báo không đo mức độ an toàn."]
            if events.filter(pl.col("country_method") == "publisher_default").height:
                limits.append("Một phần quốc gia được suy từ nhà xuất bản.")
            sem = f"canonical event_id · {q.axis} · {q.timezone} · [start,end)"
            if detail:
                eid = path[8:]
                if not events.filter(event_id=eid).height:
                    raise KeyError(eid)
                events = events.filter(event_id=eid)
                n = eligible = 1
                rows = reference.detail(events, a, l, eid)
            elif path == "/events/search":
                key = q.sort.lstrip("-")
                keys = [key, "event_id"] if key != "event_id" else [key]
                rows = (
                    events.sort(
                        keys,
                        descending=[q.sort.startswith("-")] + [False] * (len(keys) - 1),
                        nulls_last=True,
                    )
                    .slice(q.offset, q.limit)
                    .select(
                        "event_id",
                        "country",
                        "city",
                        "first_published_at",
                        "article_count",
                        "total_fatalities",
                        "total_injuries",
                    )
                    .to_dicts()
                )
            elif name == "overview":
                rows = time_kpi.totals(events)
                eligible = rows["known_any"]
                sem += " · known = at least one casualty field"
            elif name == "comparison":
                rows = compare(events, mark, q.timezone, [q.mode])
                eligible = time_kpi.totals(events)["known_any"]
                sem += (
                    " · known = any casualty indicator across scope, coverage by period in result"
                )
            elif name == "time-series":
                rows = [
                    r
                    for r in time_series(events, mark, q.timezone)[1]
                    if r["axis"] == q.axis and r["grain"] == q.grain
                ]
                eligible = sum(r["events"] for r in rows)
            elif name == "geography":
                rows = (
                    events.group_by("country", "region", "province", "city", "country_method")
                    .len(name="events")
                    .sort(
                        "events",
                        "country",
                        "region",
                        "province",
                        "city",
                        "country_method",
                        descending=[True, False, False, False, False, False],
                    )
                    .to_dicts()
                )
                eligible = n - events["country"].null_count()
            elif name == "severity":
                groups = Counter(
                    time_kpi.classify(d, i) for d, i in events.select(*time_kpi.METRICS).iter_rows()
                )
                rows = dict(sorted(groups.items()))
                eligible = n - groups["Chưa đủ thông tin"] - groups["Bị thương, tử vong chưa rõ"]
                sem += " · non-legal categories"
            elif name == "sources":
                members = l.join(events.select("event_id"), on="event_id", how="semi").join(
                    matches.select("article_key", "source"), on="article_key"
                )
                rows = (
                    members.group_by("source")
                    .agg(pl.len().alias("articles"), pl.col("event_id").n_unique().alias("events"))
                    .sort("source")
                    .to_dicts()
                )
                eligible = members.filter(pl.col("source").is_not_null())["event_id"].n_unique()
                limits.append("Một vụ có thể thuộc nhiều nguồn. Chỉ tính thành viên khớp bộ lọc.")
            else:
                rows = layers.missing(events, "Gold", None) if n else []
                eligible = n - events["incident_date"].null_count()
                sem += " · coverage of incident_date"
            stats = time_kpi.totals(events)
            if any(stats[k + "_known"] < n for k in time_kpi.METRICS):
                limits.append(
                    f"Tử vong đã biết ở {stats['total_fatalities_known']}/{n} vụ, "
                    f"bị thương ở {stats['total_injuries_known']}/{n}. Giữ NULL khi thiếu."
                )
            return _envelope(rows, "event", dataset, mark, self.key, eligible, n, sem, limits)

    def _native(self, path, name, q, params, mark, detail):
        scope = dict(params, mark=mark)
        if detail:
            scope["event_id"] = path[8:]

        def fetch(qid, **extra):
            return self.engine.execute_query(qid, scope | extra)

        stats = fetch("Qsummary")[0]
        n = eligible = stats["events"]
        limits = ["Chỉ các vụ đã ghép. Độ phủ bài báo không đo mức độ an toàn."]
        if stats["publisher"]:
            limits.append("Một phần quốc gia được suy từ nhà xuất bản.")
        sem = f"canonical event_id · {q.axis} · {q.timezone} · [start,end)"
        if detail:
            if not n:
                raise KeyError(path[8:])
            rows = fetch("Q8")[0]
        elif path == "/events/search":
            rows = fetch("Q7")
        elif name == "overview":
            rows = {
                k: v
                for k, v in stats.items()
                if k not in ("publisher", "incident_known", "country_known")
            }
            eligible = rows["known_any"]
            sem += " · known = at least one casualty field"
        elif name == "comparison":
            rows = fetch("Q2", compare=True)
            eligible = stats["known_any"]
            sem += " · known = any casualty indicator across scope, coverage by period in result"
        elif name == "time-series":
            rows = fetch("Q2")
            eligible = sum(r["events"] for r in rows)
        elif name == "geography":
            rows = fetch("Qgeo")
            eligible = stats["country_known"]
        elif name == "severity":
            rows = {r["severity"]: r["events"] for r in fetch("Q4")}
            eligible = (
                n - rows.get("Chưa đủ thông tin", 0) - rows.get("Bị thương, tử vong chưa rõ", 0)
            )
            sem += " · non-legal categories"
        elif name == "sources":
            rows = fetch("Q6")
            eligible = fetch("Qsourcecoverage")[0]["events"]
            limits.append("Một vụ có thể thuộc nhiều nguồn. Chỉ tính thành viên khớp bộ lọc.")
        else:
            rows = fetch("Qquality")
            eligible = stats["incident_known"]
            sem += " · coverage of incident_date"
        if any(stats[k + "_known"] < n for k in time_kpi.METRICS):
            limits.append(
                f"Tử vong đã biết ở {stats['total_fatalities_known']}/{n} vụ, "
                f"bị thương ở {stats['total_injuries_known']}/{n}. Giữ NULL khi thiếu."
            )
        return _envelope(
            rows, "event", self.metadata["id"], mark, self.key, eligible, n, sem, limits
        )
