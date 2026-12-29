"""Consolidate completed English survey, separating URL discovery from body proof."""

import csv
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import shutil
import unicodedata
from bs4 import BeautifulSoup
from langdetect import detect_langs, DetectorFactory
import polars as pl
from scripts.maintenance.crawl_english_sources import ARTIFACTS, ROOT, hostname, atomic_json
from scripts.maintenance.expand_english_corpus import normalize_url, parse_time
from news_platform.common.local_files import input_path_for, table_paths
from news_platform.common.local_orc import read_frame


def main():
    DetectorFactory.seed = 0
    detect_langs("Police responded to a road crash. Emergency crews helped the injured passengers.")
    report = json.loads((ARTIFACTS / "expanded_report.json").read_text(encoding="utf-8"))
    directory = Path(report["path"])
    out = ARTIFACTS / "expanded_consolidated"
    out.mkdir(parents=True, exist_ok=True)
    files = list(table_paths(directory, "*/discovered"))
    candidates = (
        pl.concat([read_frame(p).lazy() for p in files], how="diagonal_relaxed")
        .unique("url")
        .collect()
    )
    latest_rss = json.loads((ARTIFACTS / "rss_collection.json").read_text())
    rss_rows = []
    for f in table_paths(Path(latest_rss["path"]), "*"):
        for row in read_frame(f).iter_rows(named=True):
            normalized = normalize_url(row["url"])
            if not normalized:
                continue
            rss_rows.append(
                {
                    "url": normalized,
                    "source_domain": row["source_domain"],
                    "title": row["title"],
                    "date": row["published_at"],
                    "date_basis": "publication_metadata",
                    "discovery_methods": ["rss"],
                    "collected_at": row["collected_at"],
                }
            )
    if rss_rows:
        candidates = pl.concat(
            [candidates, pl.DataFrame(rss_rows, infer_schema_length=None)], how="diagonal_relaxed"
        ).unique("url", keep="last")
    candidates.write_parquet(out / "url_candidates.parquet")
    prior = json.loads((ARTIFACTS / "prior_body_language_audit.json").read_text(encoding="utf-8"))
    verified = set(prior["verified_urls"])
    seed = json.loads((ARTIFACTS / "seed_summary.json").read_text())
    bodies = {}

    def add(row, url, source, method, date=None):
        u = normalize_url(url)
        if not u:
            return
        if u in bodies and len(bodies[u]["content"]) > len(row["content"]):
            if date and not bodies[u]["publication_date"]:
                bodies[u]["publication_date"] = date
            return
        bodies[u] = {
            "url": u,
            "source_domain": source,
            "title": row.get("title") or "",
            "content": row["content"],
            "publication_date": date,
            "collected_at": row.get("collected_at"),
            "collection_method": method,
        }

    for row in read_frame(input_path_for(Path(seed["path"]) / "articles.orc")).iter_rows(
        named=True
    ):
        if row["url"] in verified:
            add(row, row["url"], hostname(row["url"]), "prior_seed")
    rss_run = json.loads((ARTIFACTS / "rss_collection.json").read_text())
    inline_verified = set()
    for f in table_paths(Path(rss_run["path"]), "*"):
        for row in read_frame(f).iter_rows(named=True):
            raw = row.get("content") or ""
            if len(raw) < 300:
                continue
            text = BeautifulSoup(raw, "html.parser").get_text("\n", strip=True)
            if len(text) < 300:
                continue
            try:
                prediction = detect_langs(text[:15000])[0]
            except Exception:
                continue
            letters = [c for c in text if c.isalpha()]
            latin = sum("LATIN" in unicodedata.name(c, "") for c in letters) / max(1, len(letters))
            if prediction.lang == "en" and prediction.prob >= 0.90 and latin >= 0.8:
                add(
                    dict(row, content=text),
                    row["url"],
                    row["source_domain"],
                    "rss_content",
                    row.get("published_at"),
                )
                inline_verified.add(normalize_url(row["url"]))
    fresh_verified = set()
    for f in table_paths(directory, "*/bodies"):
        for row in read_frame(f).iter_rows(named=True):
            if row["status"] == "english_body":
                add(row, row["url"], row["source_domain"], "expanded_body", row.get("published_at"))
                fresh_verified.add(normalize_url(row["url"]))
    frame = pl.DataFrame(list(bodies.values()), infer_schema_length=None)
    hashes = [
        hashlib.sha256(" ".join(r["content"].lower().split()).encode()).hexdigest()
        for r in frame.iter_rows(named=True)
    ]
    frame = frame.with_columns(pl.Series("content_sha256", hashes))
    frame.write_parquet(out / "verified_english_bodies.parquet")
    frame.unique("content_sha256", keep="first", maintain_order=True).write_parquet(
        out / "english_unique_content.parquet"
    )
    frame.select("url", "source_domain", "content_sha256").write_parquet(
        out / "content_duplicate_map.parquet"
    )
    (out / "verified_english_links.txt").write_text(
        "\n".join(sorted(bodies)) + "\n", encoding="utf-8"
    )
    (out / "verified_english_domains.txt").write_text(
        "\n".join(sorted({r["source_domain"] for r in bodies.values()})) + "\n", encoding="utf-8"
    )
    candidate_domains = candidates.group_by("source_domain").len().to_dicts()
    url_counts = {r["source_domain"]: r["len"] for r in candidate_domains}
    body_counts = {}
    for row in bodies.values():
        body_counts[row["source_domain"]] = body_counts.get(row["source_domain"], 0) + 1
    assert sum(body_counts.values()) == len(bodies)
    assert candidates["url"].null_count() == 0 and candidates["url"].n_unique() == candidates.height
    rss = candidates.filter(
        pl.col("discovery_methods").list.eval(pl.element().is_in(["rss", "prior_rss"])).list.any()
    )
    live = candidates.filter(
        pl.col("discovery_methods")
        .list.eval(pl.element().is_in(["rss", "homepage", "section", "sitemap"]))
        .list.any()
    )
    baseline = set()
    old_report = ARTIFACTS / "final_report.json"
    if old_report.exists():
        old = json.loads(old_report.read_text(encoding="utf-8"))
        for f in table_paths(Path(old["rss_bronze"]), "*"):
            baseline.update(normalize_url(u) for u in read_frame(f)["url"].to_list())
        from scripts.maintenance.crawl_english_sources import SEEDS

        baseline.update(normalize_url(u) for u in SEEDS.read_text().splitlines())
    end_time = datetime.now(timezone.utc)
    cutoff = end_time - timedelta(days=report["limits"]["days"])
    known_dates = [parse_time(r["publication_date"]) for r in bodies.values()]
    content_hashes = {
        hashlib.sha256(" ".join(r["content"].lower().split()).encode()).hexdigest()
        for r in bodies.values()
    }
    summary = {k: v for k, v in report.items() if k != "sources"}
    summary.update(
        url_candidates_unique=candidates.height,
        sources_with_url_candidates=len(url_counts),
        sources_with_live_discovery=live["source_domain"].n_unique(),
        url_candidates_new_vs_initial_corpus=sum(
            u not in baseline for u in candidates["url"].to_list()
        ),
        english_rss_metadata_urls=rss.height,
        english_rss_metadata_sources=rss["source_domain"].n_unique(),
        verified_english_body_urls=len(bodies),
        verified_english_body_sources=len(body_counts),
        fresh_verified_english_body_urls=len(fresh_verified),
        prior_verified_english_body_urls=len(verified),
        verified_direct_page_body_urls=len(fresh_verified | {normalize_url(u) for u in verified}),
        rss_embedded_english_text_urls=len(inline_verified),
        distinct_exact_body_hashes=len(content_hashes),
        body_publication_date_within_window=sum(
            d is not None and cutoff <= d <= end_time for d in known_dates
        ),
        body_publication_date_future=sum(d is not None and d > end_time for d in known_dates),
        body_publication_date_older_than_window=sum(
            d is not None and d < cutoff for d in known_dates
        ),
        body_publication_date_unknown=sum(d is None for d in known_dates),
    )
    atomic_json(out / "summary.json", summary)
    by_domain = {r["domain"]: r for r in report["sources"]}
    with (out / "source_counts.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(
            [
                "domain",
                "url_candidates",
                "verified_english_body_urls",
                "fresh_english_body_urls",
                "body_attempts",
                "http_errors",
                "missing_body",
                "language_review",
                "network_errors",
                "sitemap_cap_reached",
                "body_cap_reached",
                "fatal_error",
            ]
        )
        for domain in sorted(by_domain):
            r = by_domain[domain]
            st = r["body_statuses"]
            w.writerow(
                [
                    domain,
                    url_counts.get(domain, 0),
                    body_counts.get(domain, 0),
                    st.get("english_body", 0),
                    r.get("body_attempts", 0),
                    st.get("http_error", 0),
                    st.get("no_usable_body", 0),
                    st.get("language_review", 0),
                    st.get("network_error", 0),
                    r.get("sitemap_cap_reached"),
                    r.get("body_cap_reached"),
                    r.get("fatal_error", ""),
                ]
            )
    lines = [
        "BÁO CÁO MỞ RỘNG NGUỒN TIẾNG ANH",
        "Đây là một lượt khảo sát có giới hạn, không phải cam kết lấy hết lịch sử của mọi website.",
        f"Nguồn đã thử: {summary['sources_attempted']}; nguồn có URL: {len(url_counts)}.",
        f"URL ứng viên sau bỏ trùng: {candidates.height:,}. Chưa mặc nhiên là bài tiếng Anh hoặc tin tai nạn.",
        f"URL từ RSS tiếng Anh đã kiểm tra: {rss.height:,} thuộc {rss['source_domain'].n_unique()} nguồn; có thể mới chỉ có metadata.",
        f"URL có văn bản được nhận diện tiếng Anh (từ trang hoặc content RSS): {len(bodies):,}, thuộc {len(body_counts)} nguồn.",
        f"Trong đó tải mới lượt mở rộng: {len(fresh_verified):,}; kết hợp {len(verified)} bài hợp lệ lượt trước và bỏ trùng URL.",
        f"Có thêm {len(inline_verified):,} URL có văn bản tiếng Anh do RSS cung cấp; có thể trùng bài tải từ trang hoặc chỉ là phần nội dung công khai.",
        f"Nội dung trùng nguyên văn được quan sát: {len(bodies) - len(content_hashes)} URL; chưa khử trùng ngữ nghĩa hoặc ghép sự kiện.",
        f"Ngày xuất bản trong cửa sổ: {summary['body_publication_date_within_window']}; cũ hơn: {summary['body_publication_date_older_than_window']}; chưa xác định: {summary['body_publication_date_unknown']}.",
        f"Nguồn chạm giới hạn sitemap: {summary['sitemap_capped_sources']}; chạm giới hạn tải body: {summary['body_capped_sources']}.",
        "Ưu tiên 12 tháng gần nhất khi có ngày để đối chiếu; lastmod của sitemap không phải ngày xuất bản.",
        "Các nguồn có thể bao gồm báo, trang tin địa phương, blog, tổng hợp tin và website pháp lý; chưa xác minh tư cách báo chí từng tên miền.",
        "Lỗi 403/429/paywall, sitemap lỗi và nội dung thiếu được giữ trong log. Không vượt xác thực hoặc paywall.",
        "Toàn bộ dữ liệu được giữ riêng trong Bronze tiếng Anh, không nhập vào thống kê tai nạn tiếng Việt.",
        "",
        json.dumps(summary, ensure_ascii=False, indent=2),
    ]
    (ROOT / "docs/history").mkdir(parents=True, exist_ok=True)
    text = "\n".join(lines) + "\n"
    (ROOT / "docs/history/english_expansion_report.txt").write_text(text, encoding="utf-8")
    downloads = Path.home() / "Downloads/project_english_expanded"
    downloads.mkdir(exist_ok=True)
    for p in out.iterdir():
        if p.is_file():
            shutil.copy2(p, downloads / p.name)
    shutil.copy2(ROOT / "docs/history/english_expansion_report.txt", downloads / "report.txt")
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
