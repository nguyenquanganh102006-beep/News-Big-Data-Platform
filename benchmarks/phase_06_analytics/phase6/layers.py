"""Read the frozen Phase 0.1 Bronze audit and the published Silver cohort separately."""
import hashlib
import json
from pathlib import Path

import polars as pl

from phase6.inventory import RUN

ROOT = Path(__file__).resolve().parents[1]
SILVER = ROOT / "data/silver/bilingual" / RUN / "catalog.parquet"
AUDIT = ROOT / "docs/benchmark/phase_0_1"
LABELS = ("accident", "not_accident", "uncertain")
LOCATION = "province district ward city region road".split()
FIELDS = "article_key source language pub_date accident_label is_duplicate duplicate_status".split()
EXTRACT = "location_text incident_date vehicles fatalities injuries review_reasons extraction_version".split()


def bronze():
    hashes = {}

    def read(name):
        path = AUDIT / f"{name}.csv"
        hashes[path.relative_to(ROOT).as_posix()] = hashlib.sha256(
            path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
        return pl.read_csv(path)

    kinds = read("bronze_kind")
    schemas = read("schemas")
    discovered = schemas.filter(pl.col("layer") == "discovery")["rows"].sum()
    volume = read("volume").row(0, named=True)
    captured = kinds["n"].sum()
    hourly = read("clock_load").with_columns(pl.col("clock_hour").str.to_datetime())
    domains = read("by_domain").sort("domain")
    if hourly["n"].sum() != captured or volume["n"] != domains["n"].sum():
        raise ValueError("Bronze audit tables disagree")
    inventory = dict(
        snapshot="phase_0_1_20261227_112455_UTC+7", physical=captured + discovered,
        discovery_rows=discovered, captures=captured, usable=kinds["usable"].sum(),
        unique_urls=volume["n"], volume=volume, kinds=kinds.sort("kind").to_dicts(),
        languages=read("by_lang").to_dicts(), profile=read("bronze_profile").to_dicts(),
        url_conflicts=read("bronze_conflicts").to_dicts(), overlap=read("layer_overlap").to_dicts(),
        capture_fields=["system_created_at", "crawled_at", "collected_at"],
        csv_sha256_lf=hashes,
    )
    rows = []
    for unit in ("1h", "1d", "1w", "1mo"):
        buckets = hourly.group_by(pl.col("clock_hour").dt.truncate(unit)).agg(pl.col("n").sum())
        for ts, count in buckets.sort("clock_hour").iter_rows():
            rows.append(dict(metric="capture_" + unit, key=ts.isoformat(), count=count))
    for domain, count in domains.select("domain", "n").iter_rows():
        rows.append(dict(metric="unique_urls_by_domain", key=domain, count=count))
    for date, count in read("first_seen").iter_rows():
        rows.append(dict(metric="first_seen_urls", key=date, count=count))
    for kind, count, median, p95 in read("capture_lag").sort("kind").select(
            "kind", "valid_lag", "median_hours", "p95_hours").iter_rows():
        rows.append(dict(metric="valid_lag", key=kind, count=count, median_hours=median, p95_hours=p95))
    load = read("all_capture5")
    inventory.update(active_5min=load.height, peak_5min=load["n"].max(),
                     median_5min=load["n"].median(), english_runs=read("crawl_turns").height)
    for row in rows:
        row.setdefault("median_hours", None)
        row.setdefault("p95_hours", None)
    return inventory, rows


def classify(catalog, links):
    if (catalog["article_key"].null_count() or catalog["article_key"].n_unique() != catalog.height
            or catalog["is_duplicate"].null_count() or links["article_key"].n_unique() != links.height):
        raise ValueError("Ambiguous Silver or membership identity")
    kept = catalog.filter(~pl.col("is_duplicate"))
    if not set(kept["accident_label"]) <= set(LABELS):
        raise ValueError("Unexpected classification label")
    frame = kept.select("article_key", "source", "language", "accident_label",
                        pl.col("pub_date").dt.convert_time_zone("UTC").dt.strftime("%Y-%m")
                        .fill_null("unknown").alias("month")).join(
                            links.select("article_key", "event_id"), on="article_key", how="left")
    counts = [pl.len().alias("articles"), pl.col("event_id").drop_nulls().n_unique().alias("events")]
    counts += [(pl.col("accident_label") == label).sum().alias(label) for label in LABELS]
    tables = {}
    for keys in (["source"], ["source", "month"], ["language"], ["month"], ["source", "language"]):
        tables[tuple(keys)] = frame.group_by(keys).agg(counts).sort(keys).with_columns(
            [(pl.col(label) / pl.col("articles")).alias(label + "_rate") for label in LABELS])
    f1 = pl.concat([tables[("source",)].with_columns(pl.lit("all").alias("month")),
                    tables[("source", "month")]], how="diagonal").select(
                        "source", "month", "articles", "accident", "accident_rate", "events")
    g2 = pl.concat([df.drop("events").with_columns(pl.lit("+".join(keys)).alias("dimension"))
                    for keys, df in tables.items() if keys != ("source", "month")], how="diagonal")
    return f1.to_dicts(), g2.to_dicts()


def missing(frame, level, keys):
    event = level == "Gold"
    loc = LOCATION + ["location_full" if event else "location_text"]
    vehicle = (pl.col("vehicles_involved").str.json_decode(pl.List(pl.String)) if event
               else pl.col("vehicles"))
    flags = {
        "location": ~pl.any_horizontal([pl.col(k).fill_null("").str.strip_chars() != "" for k in loc]),
        "incident_date": pl.col("incident_date").fill_null("").str.strip_chars() == "",
        "vehicles": vehicle.list.len().fill_null(0) == 0,
        "fatalities": pl.col("total_fatalities" if event else "fatalities").is_null(),
        "injuries": pl.col("total_injuries" if event else "injuries").is_null(),
    }
    counts = [pl.len().alias("records")] + [expr.sum().alias(k) for k, expr in flags.items()]
    grouped = frame.group_by(keys).agg(counts).sort(keys) if keys else frame.select(counts)
    return grouped.with_columns([
        (pl.col(k) / pl.col("records")).alias(k + "_missing_rate") for k in flags
    ]).with_columns(pl.lit(level).alias("layer"), pl.lit(keys or "all").alias("dimension")).to_dicts()


def run(events, articles, links):
    b, crawl = bronze()
    catalog = pl.read_parquet(SILVER, columns=FIELDS, parallel="none")
    selected = catalog.filter(~pl.col("is_duplicate") & (pl.col("accident_label") == "accident"))
    if (selected.height != articles.height or set(selected["article_key"]) != set(articles["article_key"])
            or not set(links["article_key"]) <= set(selected["article_key"])):
        raise ValueError("Gold inputs differ from confirmed Silver articles")
    extracted = (pl.scan_parquet(SILVER, parallel="none").filter(
        ~pl.col("is_duplicate") & (pl.col("accident_label") == "accident"))
        .select(FIELDS + LOCATION + EXTRACT).collect())
    f1, g2 = classify(catalog, links)
    sources = links.join(selected.select("article_key", "source"), on="article_key").select(
        "event_id", "source").unique()
    g1 = (missing(extracted, "Silver", None) + missing(events, "Gold", None)
          + missing(extracted, "Silver", "source") + missing(extracted, "Silver", "language")
          + missing(events, "Gold", "languages") + missing(events.join(sources, on="event_id"), "Gold", "source"))
    for row in g1:
        for key in ("source", "language", "languages"):
            row.setdefault(key, None)
    duplicate = catalog["is_duplicate"].sum()
    retained = catalog.height - duplicate
    labels = {k: catalog.filter(~pl.col("is_duplicate") & (pl.col("accident_label") == k)).height for k in LABELS}
    top = max((row for row in f1 if row["month"] == "all"), key=lambda row: row["accident"])
    pointer = ROOT / "data_artifacts/dashboard_snapshots" / ("bilingual_" + RUN) / "manifest.json"
    published = json.loads(pointer.read_text(encoding="utf-8"))["pipeline_counts"]
    pending = published["gold"]["pending_reviews"]
    if (published["silver"]["records"] != catalog.height or published["content_dedup"]["duplicates"] != duplicate
            or published["filter"] != dict(labels, records=retained) or links.height + pending != articles.height):
        raise ValueError("Published cohort totals disagree")
    s = dict(run=RUN, records=catalog.height, duplicates=duplicate, retained=retained, labels=labels,
             sources=catalog["source"].n_unique(), languages=sorted(catalog["language"].unique()),
             first_publication=str(catalog["pub_date"].min()), last_publication=str(catalog["pub_date"].max()),
             duplicate_status=catalog.group_by("duplicate_status").len().sort("duplicate_status").to_dicts(),
             extractor_versions=sorted(extracted["extraction_version"].drop_nulls().unique()),
             extraction_review=extracted.filter(pl.col("review_reasons").list.len() > 0).height)
    flow = [dict(snapshot=b["snapshot"], stage=k, count=b[k]) for k in (
        "physical", "discovery_rows", "captures", "usable", "unique_urls")]
    flow.extend(dict(snapshot=RUN, stage=k, count=v) for k, v in dict(
        silver=catalog.height, duplicate=duplicate, retained=retained, **labels,
        linked_articles=links.height, events=events.height, pending_review=pending).items())
    return {
        "F1": dict(name="Nguồn đưa tin", question="Nguồn nào đăng nhiều bài tai nạn và bao nhiêu vụ?",
            source="Silver catalog + canonical_event_articles", fields="source, pub_date, accident_label, is_duplicate, article_key, event_id",
            rules="Mẫu số gồm bài giữ lại của nguồn, kể cả uncertain. Tháng đăng UTC, unknown nếu thiếu, all cho toàn kỳ.",
            insight=f"{top['source']} đứng đầu với {top['accident']}/{top['articles']} bài tai nạn, liên kết tới {top['events']} vụ. Số bài gồm cả tin chưa ghép.",
            limits="Một vụ có thể được nhiều nguồn đưa tin qua nhiều tháng. Không cộng số vụ giữa các nhóm.",
            improve="Lưu lịch hoạt động nguồn để phân biệt ngày vắng tin và ngày không thu.",
            status="READY", total=retained, eligible=retained, rows=f1,
            operations="Exclude duplicates, left join article_key, group by source and publication month or source, count labels and distinct event_id"),
        "G1": dict(name="Thiếu trường ở hai cấp", question="Thiếu thông tin gì trong bài và vụ?",
            source="Silver catalog + canonical_dashboard_events + canonical_event_articles",
            fields="article_key, source, language(s), event_id, incident_date, location_text/full, province, region, district, ward, city, road, vehicles(_involved), (total_)fatalities/injuries",
            rules="Đếm thiếu ngày xảy ra, địa điểm dưới cấp quốc gia trống, danh sách xe rỗng, thương vong NULL. Tỷ lệ trên records. Một vụ một lần mỗi nguồn.",
            insight=f"Thiếu ngày xảy ra ở {g1[0]['incident_date']}/{selected.height} bài và {g1[1]['incident_date']}/{events.height} vụ. Phân tích ngày xảy ra chỉ bao phủ một phần.",
            limits="Hai mẫu số riêng. Trường có giá trị vẫn có thể suy luận hoặc sai.",
            improve="Lưu độ chính xác ngày và bằng chứng từng trường khi tổng hợp.",
            status="READY", total=selected.height, eligible=selected.height, rows=g1,
            operations="Count missing fields by layer, language and distinct event-source pairs. Coverage denominator here is confirmed Silver articles"),
        "G2": dict(name="Phân bố nhãn", question="Tỷ lệ từng nhãn lọc thay đổi ra sao?",
            source="Silver catalog", fields="source, language, pub_date, is_duplicate, accident_label",
            rules="Tỷ lệ tính riêng trong mỗi nhóm sau khử trùng, tháng đăng UTC hoặc unknown.",
            insight=f"Có {labels['uncertain']}/{retained} bài chưa chắc chắn. {selected.height} bài xác định tai nạn chỉ là kết quả phân loại hiện tại.",
            limits="Chưa có nhãn chuẩn độc lập để tính recall.", improve="Kiểm tra thủ công theo nguồn và ngôn ngữ.",
            status="READY", total=retained, eligible=retained, rows=g2,
            operations="Exclude duplicates, group separately by source, language, publication month and source × language, count and divide by group size"),
        "I1": dict(name="Đối chiếu các lớp", question="Bao nhiêu bản ghi ở từng bước?",
            source="Bronze audit 27/12 + Silver và Gold 01/12", fields="rows, normalized URL, article_key, is_duplicate, accident_label, event_id, pending_reviews",
            rules="Hai phạm vi độc lập. Chỉ đối chiếu từ Silver sang Gold trong cùng bản công bố.",
            insight=f"{selected.height} bài tai nạn gồm {links.height} bài được gắn vào {events.height} vụ và {pending} bài chờ ghép. Bài chờ chưa tạo vụ.",
            limits="Không có cùng cohort Bronze để tính tỷ lệ loại từ đầu.", improve="Lưu danh sách tệp Bronze tại thời điểm tạo Silver.",
            status="PARTIAL", total=catalog.height, eligible=catalog.height, rows=flow,
            operations="Union separately labelled counts by snapshot and stage, validate partition of confirmed Silver articles"),
        "I2": dict(name="Tải thu thập", question="Các đợt thu dồn tải đến mức nào?",
            source="Kiểm kê Bronze Phase 0.1 ngày 27/12/2026", fields="domain, normalized URL, captured timestamp, publication timestamp, kind",
            rules="Giờ Việt Nam, tuần từ thứ Hai. Đếm lần thu theo kỳ hoạt động, URL duy nhất theo miền, trễ đăng đến thu hợp lệ theo giờ.",
            insight=f"{b['volume']['domains']} miền, {b['active_5min']} khoảng 5 phút có tải. Đỉnh {b['peak_5min']} dòng so với trung vị {b['median_5min']} do thu theo đợt gồm cả lịch sử.",
            limits="Không suy ra lịch chạy liên tục hay số bài xuất bản từ số dòng thu. Chỉ có mã lượt cho một phần RSS.",
            improve="Bổ sung run_id và trạng thái từng feed kể cả khi không có bài.",
            status="PARTIAL", total=b["captures"], eligible=sum(k["captured"] for k in b["kinds"]), rows=crawl,
            operations="Roll up capture counts by hour/day/week/month, report distinct URLs by domain and first seen day, valid lag by type"),
    }, {"bronze": b, "silver": s}
