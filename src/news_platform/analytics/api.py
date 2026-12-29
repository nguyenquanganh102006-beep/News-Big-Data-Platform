"""Direct MongoDB Gold analytics with one snapshot per HTTP request."""

from contextlib import contextmanager
from collections import Counter
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import local
import argparse
import json
import logging
import os
from urllib.parse import parse_qs, unquote, urlsplit

from news_platform.common.telemetry import stage

import polars as pl

from news_platform.analytics.engines.base import NAMES, Snapshot
from news_platform.analytics.engines.native import Plan
from news_platform.analytics.engines.plans import query
from news_platform.analytics.engines.queries import execute
from news_platform.analytics.mongo_queries import run
from news_platform.analytics.integration import AnalyticsService
from news_platform.analytics.identity import key

LOG = logging.getLogger(__name__)
UTC = pl.Datetime("us", "UTC")


def schema(strings, **typed):
    return {**dict.fromkeys(strings.split(), pl.String), **typed}


SCHEMAS = {
    "events": schema(
        "event_id anchor_article_key province district ward location_full vehicles_involved "
        "aggregation_evidence review_reasons aggregation_version country region city road "
        "incident_date languages country_method",
        **dict.fromkeys(
            "anchor_published_at first_published_at last_published_at time_occurred "
            "created_at updated_at".split(),
            UTC,
        ),
        **dict.fromkeys("total_fatalities total_injuries article_count".split(), pl.Int64),
    ),
    "articles": schema(
        "article_key source url title description province district ward vehicles flags "
        "extraction_payload input_fingerprint country region city road incident_date language "
        "country_method publisher_country",
        published_at=UTC,
        ingested_at=UTC,
        fatalities=pl.Int64,
        injuries=pl.Int64,
    ),
    "links": schema(
        "article_key event_id decision score_details match_version config_fingerprint model_fingerprint",
        assigned_at=UTC,
        match_score=pl.Float64,
    ),
    "reviews": schema("article_key status reasons"),
    "catalog": schema(
        "article_key source language accident_label published_at duplicate_status collected_at "
        "filter_version duplicate_algorithm",
        is_duplicate=pl.Boolean,
        pub_date=UTC,
    ),
    "extracted": schema(
        "article_key language source published_at extraction_version incident_date incident_time_text "
        "location_text country country_method city province district region ward road evidence_json",
        review_reasons=pl.List(pl.String),
        vehicles=pl.List(pl.String),
        fatalities=pl.Int64,
        injuries=pl.Int64,
    ),
}
QUERY_IDS = frozenset({"Q1", "Q2", "Q3", "Q4", "Q5", "Q6", "Q7", "Q8", "Q9", "AQ6.H2"})

# Reference quality labels are deliberately separate from observed coverage.
CAPABILITIES = {
    "A1": "Số vụ",
    "A2": "Tử vong",
    "A3": "Bị thương",
    "A4": "Phân bố thương vong",
    "A5": "So sánh kỳ",
    "B1": "Số vụ theo kỳ",
    "B2": "Thương vong theo kỳ",
    "B4": "Ngày trong tuần",
    "B6": "Lễ và Tết Việt Nam năm 2026",
    "C1": "Quốc gia",
    "C2": "Địa phương",
    "C3": "Thương vong theo địa phương",
    "C4": "Bản đồ hành chính",
    "C5": "Bản đồ thành phố",
    "E2": "Mức độ nghiêm trọng",
    "E4": "Thương vong mỗi vụ",
    "F1": "Nguồn đưa tin",
    "F2": "Ngôn ngữ bài và vụ",
    "F3": "Bài và nguồn trên vụ",
    "F4": "Khoảng đưa tin",
    "G1": "Thiếu trường",
    "G2": "Nhãn bộ lọc",
    "G3": "Tỷ lệ ghép vụ",
    "H1": "Tìm từ khóa",
    "H2": "Lọc kết hợp",
    "H3": "Chi tiết sự kiện",
    "I1": "Đối chiếu các lớp",
    "I2": "Tải thu thập",
}
READY = frozenset("A1 F1 F2 F3 F4 G1 G2 G3 H1 H2 H3".split())
CAPABILITY_PATH = "/analytics/capability/"
NATIVE_REPORTS = {
    "A1": ("AQ1.A1", "Chỉ đếm vụ đã ghép."),
    "A2": ("AQ1.A2", "Thiếu số tử vong được giữ trống."),
    "A3": ("AQ1.A3", "Thiếu số bị thương được giữ trống."),
    "A4": ("AQ1.A4", "Mẫu số gồm cả vụ thiếu dữ liệu."),
    "E2": ("AQ1.E2", "Nhóm phân tích không xác định trách nhiệm pháp lý."),
    "E4": ("AQ1.E4", "Mỗi chỉ số có mẫu số riêng. Không cộng thống kê giữa các ô."),
    "F1": ("AQ5.F1", "Một vụ có thể xuất hiện trong nhiều nguồn và nhiều tháng."),
    "F3": ("AQ5.F3", "Bản đăng lại có thể làm tăng số bài."),
    "G2": ("AQ4.G2", "Nhãn do hệ thống gán, chưa có nhãn kiểm chứng độc lập."),
    "G3": ("AQ7.G3", "Tỷ lệ ghép không đo độ chính xác của quyết định."),
    "H1": ("AQ6.H1", "Tìm trong tiêu đề và mô tả bài Gold."),
}


def _value(value, dtype):
    if value is None:
        return None
    if dtype == UTC and isinstance(value, str):
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    if isinstance(dtype, pl.List) and isinstance(value, str):
        return json.loads(value)
    if dtype == pl.String and isinstance(value, (list, dict)):
        return json.dumps(value, ensure_ascii=False)
    if dtype == pl.String and isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def frame(name, rows):
    spec = SCHEMAS[name]
    records = []
    pk = key(name)
    for row in rows:
        identifier = row.get(pk, row.get("_id"))
        if (
            not isinstance(identifier, str)
            or not identifier
            or row.get("_id", identifier) != identifier
        ):
            raise ValueError(f"Invalid Gold identity for {name}")
        records.append(
            {
                field: _value(identifier if field == pk else row.get(field), dtype)
                for field, dtype in spec.items()
            }
        )
    result = pl.from_dicts(records, schema=spec)
    if result[pk].n_unique() != result.height:
        raise ValueError(f"Duplicate Gold identity for {name}")
    return result


class MongoAnalytics:
    """All nested reads on an HTTP thread share the revision fence and snapshot."""

    def __init__(self, db, *, merged=False):
        self.db = db
        self.merged = merged
        self._thread = local()

    def collection_name(self, name):
        # Catalog and extracted are immutable Silver lineage, even on the merged API.
        if self.merged and name in {"events", "articles", "links", "reviews"}:
            return "merged_" + name
        return name

    def collection(self, name):
        return self.db[self.collection_name(name)]

    @property
    def session(self):
        return self._thread.session

    @contextmanager
    def pin(self):
        if getattr(self._thread, "snapshot", None) is not None:
            yield self._thread.snapshot
            return
        with stage("analytics_snapshot"), self.db.client.start_session(snapshot=True) as session:
            head = self.db.head.find_one({"_id": "gold"}, {"revision": 1}, session=session)
            if head is None:
                raise RuntimeError("MongoDB Gold head is unavailable")
            revision = head["revision"]
            stamp = datetime(1970, 1, 1, tzinfo=timezone.utc)
            if revision:
                marker = self.db.revisions.find_one(
                    {"_id": revision}, {"committed_at": 1}, session=session
                )
                if not marker:
                    raise RuntimeError("Missing Gold commit timestamp")
                stamp = marker["committed_at"]
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=timezone.utc)
            if self.merged:
                publication = self.db.head.find_one(
                    {"_id": "merged"}, {"revision": 1, "committed_at": 1}, session=session
                )
                if (
                    not publication
                    or not 0 < publication["revision"] < 2**21
                    or not 0 <= revision < 2**32
                ):
                    raise RuntimeError("Missing or invalid merged Gold publication")
                # Unique for each pair and exactly representable by JavaScript.
                revision = (publication["revision"] << 32) | revision
                published = publication["committed_at"]
                if published.tzinfo is None:
                    published = published.replace(tzinfo=timezone.utc)
                stamp = max(stamp, published)
            self._thread.snapshot = Snapshot("gold", stamp.isoformat(), SCHEMAS, revision)
            self._thread.session = session
            try:
                yield self._thread.snapshot
            finally:
                del self._thread.session, self._thread.snapshot

    def get_watermark(self):
        with self.pin() as snap:
            return snap.watermark

    def read_table(self, name):
        fields = dict.fromkeys(SCHEMAS[name], 1)
        with self.pin():
            return frame(name, self.collection(name).find({}, fields, session=self.session))

    def execute_query(self, qid, params=None):
        with self.pin() as snap:
            if qid.startswith("Q") or qid == "AQ6.H2":
                return query(self, snap, qid, params or {}, runner=run)

            def group(table, keys, predicate=None):
                tests = [(predicate[0], "contains", predicate[1])] if predicate else []
                plan = Plan(table, tuple(keys), tests, measures={"n": ("count", None)})
                return [tuple(row[k] for k in keys) + (row["n"],) for row in run(self, snap, plan)]

            return execute(group, qid, params or {})

    def geography(self, snapshot, code):
        from news_platform.analytics import geo

        return geo.run(self.read_table("events"), None, None)[code]


def dashboard_event_fields(engine, rows):
    """Load only the current page's members inside the existing Gold snapshot."""
    from news_platform.dashboard.article_links import representative_urls

    ids = [row["event_id"] for row in rows]
    if not ids:
        return
    session = engine.session
    events = {
        e["_id"]: e
        for e in engine.collection("events").find(
            {"_id": {"$in": ids}},
            {"anchor_article_key": 1, "province": 1, "region": 1},
            session=session,
        )
    }
    links = [
        (r["event_id"], r["_id"])
        for r in engine.collection("links").find(
            {"event_id": {"$in": ids}}, {"event_id": 1}, session=session
        )
    ]
    articles = engine.collection("articles").find(
        {"_id": {"$in": [key for _, key in links]}}, {"url": 1}, session=session
    )
    urls = representative_urls(
        {key: e.get("anchor_article_key") for key, e in events.items()},
        links,
        ((r["_id"], r.get("url")) for r in articles),
    )
    for row in rows:
        event = events.get(row["event_id"], {})
        row.update(
            article_url=urls.get(row["event_id"]),
            province=event.get("province") or event.get("region"),
        )


class LiveAnalytics(AnalyticsService):
    """Use Phase 6 dashboard response semantics with the actual committed revision."""

    def __init__(self, engine, snapshot):
        self.engine = engine
        self.key = snapshot.key
        self.metadata = {"id": f"gold:{snapshot.revision}", "watermark": snapshot.watermark}

    def get(self, path, **params):
        if not path.startswith(CAPABILITY_PATH):
            return super().get(path, **params)
        code = path.removeprefix(CAPABILITY_PATH)
        if code not in CAPABILITIES or code == "I2":
            raise KeyError(code)
        with self.engine.pin() as snapshot:
            if self.metadata["id"] != f"gold:{snapshot.revision}":
                raise RuntimeError("Changed revision")
            response = self._report(snapshot, code, params)
            return {
                "capability": code,
                "reference_status": "READY" if code in READY else "PARTIAL",
                "dataset_version": self.metadata["id"],
                "watermark": snapshot.watermark,
                "revision": snapshot.revision,
                "data_semantics": CAPABILITIES[code],
                **response,
            }

    def _report(self, snapshot, code, params):
        from news_platform.analytics import layers, membership, time_kpi
        from news_platform.analytics.integration import Request

        if code in {"A5", "H2", "B1", "B2", "I1"}:
            route = {
                "A5": "/analytics/comparison",
                "H2": "/events/search",
                "I1": "/analytics/pipeline",
            }.get(code, "/analytics/time-series")
            result = super().get(route, **params)
            if code == "B1":
                result["result"] = [
                    {k: row[k] for k in ("axis", "grain", "start", "events")}
                    for row in result["result"]
                ]
            return result
        if code == "H3":
            if set(params) != {"event_id"} or params["event_id"] == "search":
                raise ValueError("An event ID is required")
            return super().get("/events/" + params["event_id"])
        if code == "H1":
            if (
                set(params) - {"term", "fold", "offset", "limit"}
                or not params.get("term", "").strip()
            ):
                raise ValueError("Supply a search term")
            Request(**params)
        elif params:
            raise ValueError("This report covers the full revision")
        if code in NATIVE_REPORTS:
            query, limit = NATIVE_REPORTS[code]
            return {"result": self.engine.execute_query(query, params), "limitations": [limit]}
        if code.startswith("C"):
            feature = self.engine.geography(snapshot, code)
        elif code in ("F2", "F4"):
            feature = membership.run(**{k: self.engine.read_table(k) for k in NAMES})[code]
        elif code in ("B4", "B6"):
            events = self.engine.read_table("events").with_columns(
                pl.col("incident_date").str.to_date("%Y-%m-%d", strict=False).alias("occurred"),
                *(pl.when(pl.col(k) >= 0).then(pl.col(k)).alias(k) for k in time_kpi.METRICS),
            )
            if code == "B4":
                dates = events["occurred"].drop_nulls().to_list()
                return {
                    "result": time_kpi.weekdays(dates),
                    "known_records": len(dates),
                    "total_records": len(events),
                    "limitations": [
                        "Chỉ đếm ngày xảy ra đã biết. Hai dòng cuối gộp các ngày trong tuần."
                    ],
                }
            vn = events.filter(
                pl.col("country").is_in(["Vietnam", "VN", "VNM", "Việt Nam"]),
                pl.col("country_method") != "publisher_default",
            )
            rows = time_kpi.holidays(vn)
            return {
                "result": rows,
                "known_records": sum(r["events"] for r in rows),
                "total_records": len(vn),
                "limitations": [
                    "Chỉ các kỳ nghỉ Việt Nam năm 2026. Loại quốc gia suy theo nguồn hoặc thiếu căn cứ.",
                    "Ngày thiếu tin không chứng minh không có tai nạn.",
                ],
            }
        elif code == "G1":
            events = self.engine.read_table("events")
            articles = self.engine.read_table("articles")
            extracted = self.engine.read_table("extracted").join(
                articles.select("article_key"), on="article_key", how="semi"
            )
            sources = (
                self.engine.read_table("links")
                .join(articles.select("article_key", "source"), on="article_key")
                .select("event_id", "source")
                .unique()
            )
            rows = []
            for data, level, dimensions in (
                (extracted, "Silver", (None, "source", "language")),
                (events, "Gold", (None, "languages")),
                (events.join(sources, on="event_id"), "Gold", ("source",)),
            ):
                if data.height:
                    for dimension in dimensions:
                        rows.extend(layers.missing(data, level, dimension))
            for row in rows:
                for field in ("language", "languages", "source"):
                    row.setdefault(field, None)
            return {
                "result": rows,
                "limitations": ["Tính riêng bài đủ điều kiện vào Gold và vụ đã ghép."],
            }
        else:
            raise KeyError(code)
        return {
            "result": feature["rows"],
            "known_records": feature["eligible"],
            "total_records": feature["total"],
            "observed_status": feature["status"],
            "data_semantics": feature["rules"],
            "limitations": [feature["limits"]],
        }


def dashboard_params(query):
    parsed = parse_qs(query, keep_blank_values=True, max_num_fields=24)
    if any(len(values) != 1 for values in parsed.values()):
        raise ValueError("Repeat query parameters are unsupported")
    params = {key: val[0] for key, val in parsed.items()}
    for name in ("offset", "limit", "fatal_min", "injury_min"):
        if name in params:
            params[name] = int(params[name])
    if "fold" in params:
        if params["fold"] not in ("true", "false"):
            raise ValueError("Expected a boolean for fold")
        params["fold"] = params["fold"] == "true"
    return params


def crawl_inventory(medallion):
    """Report committed Bronze captures by partition, with independent provenance."""
    counts = Counter()
    for path, manifest in medallion.manifests("bronze"):
        partition = path.split("/")[1]
        counts[partition] += manifest["rows"]
    return {
        "result": [
            {"partition": partition, "captures": count}
            for partition, count in sorted(counts.items())
        ],
        "dataset_version": "hdfs-bronze",
        "revision": None,
        "unit": "capture",
        "data_semantics": "Counts by Bronze partition from committed HDFS manifests",
        "limitations": ["A capture can repeat an article. There is no shared Gold revision."],
    }


def capture_metrics(medallion):
    """Explicit detailed Bronze audit, independent of the fast manifest inventory."""
    from news_platform.preprocessing.rss_generic import parse_rss_date, VN_TZ
    from news_platform.preprocessing.utils import dedup_normalize_article_url
    from news_platform.analytics.engines.queries import pct

    buckets, first_seen, domains, lag = Counter(), {}, Counter(), {}
    total = dated = 0
    for _, manifest in medallion.manifests("bronze"):
        for row in medallion.rows(manifest):
            total += 1
            stamp = parse_rss_date(
                row.get("crawled_at") or row.get("collected_at") or row.get("system_created_at")
            )
            url = dedup_normalize_article_url(row.get("link") or row.get("url"))
            if url and url not in first_seen:
                domains[urlsplit(url).hostname] += 1
                first_seen[url] = None
            if not stamp:
                continue
            dated += 1
            local = stamp.astimezone(VN_TZ)
            if url and (first_seen[url] is None or first_seen[url] > local):
                first_seen[url] = local
            for unit, pattern in (
                ("1h", "%Y-%m-%dT%H:00"),
                ("1d", "%Y-%m-%d"),
                ("1w", "%G-W%V"),
                ("1mo", "%Y-%m"),
            ):
                buckets["capture_" + unit, local.strftime(pattern)] += 1
            published = parse_rss_date(row.get("pub_date") or row.get("published_at"))
            if published and stamp >= published:
                kind = row.get("kind") or manifest["observation"].split("/", 1)[0]
                lag.setdefault(kind, []).append((stamp - published).total_seconds() / 3600)
    for stamp in first_seen.values():
        if stamp:
            buckets["first_seen_urls", stamp.date().isoformat()] += 1
    for domain, count in domains.items():
        buckets["unique_urls_by_domain", domain] = count
    rows = [
        dict(metric=metric, key=k, count=count) for (metric, k), count in sorted(buckets.items())
    ]
    for kind, values in sorted(lag.items()):
        values.sort()
        rows.append(
            dict(
                metric="valid_lag",
                key=kind,
                count=len(values),
                median_hours=pct(values, 0.5),
                p95_hours=pct(values, 0.95),
            )
        )
    return {
        "result": rows,
        "capability": "I2",
        "reference_status": "PARTIAL",
        "dataset_version": "hdfs-bronze",
        "revision": None,
        "unit": "capture",
        "known_records": dated,
        "total_records": total,
        "data_semantics": "Lần thu theo giờ Việt Nam, URL chuẩn hóa và độ trễ hợp lệ theo giờ",
        "limitations": ["Lần thu có thể lặp bài. Bronze độc lập với revision Gold."],
    }


def serve(db, address, *, merged=False):
    engine = MongoAnalytics(db, merged=merged)

    class Handler(BaseHTTPRequestHandler):
        def reply(self, status_code, data):
            body = json.dumps(
                data, ensure_ascii=False, default=_json_value, allow_nan=False
            ).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            url = urlsplit(self.path)
            path = unquote(url.path)
            if path == "/health":
                try:
                    with engine.pin() as snapshot:
                        self.reply(
                            200,
                            {"status": "ok", "backend": "mongodb", "revision": snapshot.revision},
                        )
                except Exception:
                    LOG.exception("MongoDB health check failed")
                    self.reply(503, {"error": "MongoDB Gold unavailable"})
                return
            if path in ("/analytics/crawl", CAPABILITY_PATH + "I2"):
                from news_platform.storage.medallion import Medallion

                try:
                    if url.query:
                        raise ValueError("Crawl inventory covers all committed partitions")
                    inventory = (
                        crawl_inventory if path == "/analytics/crawl" else capture_metrics
                    )(Medallion())
                    self.reply(200, inventory)
                except ValueError:
                    self.reply(400, {"error": "invalid crawl inventory request"})
                except Exception:
                    LOG.exception("Bronze inventory failed")
                    self.reply(503, {"error": "Bronze inventory unavailable"})
                return
            if not path.startswith(("/analytics/", "/events/")):
                self.reply(404, {"error": "unknown endpoint"})
                return
            try:
                params = dashboard_params(url.query)
                with engine.pin() as pinned:
                    enrich = (
                        path in ("/events/search", CAPABILITY_PATH + "H2")
                        and params.pop("dashboard", "") == "1"
                    )
                    result = LiveAnalytics(engine, pinned).get(path, **params)
                    if enrich:
                        dashboard_event_fields(engine, result["result"])
                    response = {**result, "revision": pinned.revision}
                self.reply(200, response)
            except KeyError:
                self.reply(404, {"error": "unknown endpoint or event"})
            except (ValueError, TypeError):
                self.reply(400, {"error": "invalid query parameters"})
            except Exception:
                LOG.exception("Analytics query failed")
                self.reply(503, {"error": "MongoDB Gold unavailable"})

        def do_POST(self):
            path = urlsplit(self.path).path
            qid = unquote(path.removeprefix("/analytics/"))
            if not path.startswith("/analytics/") or qid not in QUERY_IDS:
                self.reply(404, {"error": "unknown analytical query"})
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 <= size <= 16384:
                    raise ValueError("Invalid request size")
                params = json.loads(self.rfile.read(size)) if size else {}
                with engine.pin() as pinned:
                    result = engine.execute_query(qid, params)
                    response = {
                        "query_id": qid,
                        "result": result,
                        "revision": pinned.revision,
                        "as_of": pinned.watermark,
                    }
                self.reply(200, response)
            except (ValueError, TypeError, KeyError):
                self.reply(400, {"error": "invalid query parameters"})
            except Exception:
                LOG.exception("Analytics query failed")
                self.reply(503, {"error": "MongoDB Gold unavailable"})

    with ThreadingHTTPServer(address, Handler) as server:
        server.serve_forever()


def _json_value(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(type(value))


def main():
    from pymongo import MongoClient

    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--db",
        default=os.environ.get("PHASE7_MONGO_DB", os.environ.get("PHASE7_GOLD_DB", "phase7_gold")),
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8084)
    parser.add_argument("--merged", action="store_true", help="Read published merged Gold views")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    with MongoClient(
        os.environ.get("PHASE7_MONGO_URI", "mongodb://127.0.0.1:27017"),
        serverSelectionTimeoutMS=5000,
        tz_aware=True,
    ) as mongo:
        serve(mongo[args.db], (args.host, args.port), merged=args.merged)


if __name__ == "__main__":
    main()
