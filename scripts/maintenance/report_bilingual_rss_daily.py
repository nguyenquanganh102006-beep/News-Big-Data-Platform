"""Daily RSS coverage, using publication dates in Vietnam and distinct URLs."""

import csv
from datetime import datetime, timedelta
import json
from pathlib import Path
from zoneinfo import ZoneInfo
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from news_platform.common.bronze_layout import original_path, source_files
from news_platform.common.local_files import input_path_for
from news_platform.common.local_orc import read_frame
from news_platform.config import RSS_SOURCES
from news_platform.preprocessing.rss_generic import parse_rss_date
from scripts.maintenance.expand_english_corpus import normalize_url


def main():
    today = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date()
    out = ROOT / "data_artifacts" / ("rss_daily_" + today.strftime("%Y%m%d"))
    crawl = json.loads((out / "vn_crawl.json").read_text(encoding="utf-8"))
    current = {input_path_for(v["path"]).resolve() for v in crawl["sources"].values()}
    vi = {}
    en = {}
    old_vi = set()
    current_vi = set()
    invalid = 0

    def add(target, row, source):
        nonlocal invalid
        url = normalize_url(row.get("url") or row.get("link") or "")
        try:
            dt = parse_rss_date(row.get("published_at") or row.get("pub_date"))
        except (ValueError, TypeError):
            dt = None
        if not url or dt is None:
            invalid += 1
            return None
        date = dt.astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).date().isoformat()
        value = {"date": date, "source": source}
        if url not in target or date < target[url]["date"]:
            target[url] = value
        return url

    for name, settings in RSS_SOURCES.items():
        for path in source_files(Path(settings["bronze_dir"]).parent, name):
            logical = original_path(path)
            if logical.name.startswith("history_"):
                continue
            collected = path.resolve() in current or logical.resolve() in current
            for row in read_frame(path).iter_rows(named=True):
                url = add(vi, row, name)
                if url:
                    (current_vi if collected else old_vi).add(url)
    for path in source_files(ROOT / "data/bronze", "english/rss"):
        for row in read_frame(path).iter_rows(named=True):
            add(en, row, row["source_domain"])
    both = dict(vi)
    for url, value in en.items():
        if url not in both or value["date"] < both[url]["date"]:
            both[url] = value
    rows = []
    for i in range(6, -1, -1):
        date = (today - timedelta(days=i)).isoformat()
        rows.append(
            {
                "date_vn": date,
                "vietnamese_rss_urls": sum(v["date"] == date for v in vi.values()),
                "english_rss_urls": sum(v["date"] == date for v in en.values()),
                "combined_unique_urls": sum(v["date"] == date for v in both.values()),
            }
        )
    with (out / "bilingual_daily.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    report = {
        "report_date": today.isoformat(),
        "timezone": "Asia/Ho_Chi_Minh",
        "vn_latest_crawl": {
            "sources": len(crawl["sources"]),
            "records": crawl["records"],
            "errors": crawl["errors"],
            "completed_at": crawl["completed_at"],
            "new_urls": len(current_vi - old_vi),
        },
        "rss_archive_vietnamese_urls": len(vi),
        "rss_archive_english_urls": len(en),
        "rss_archive_combined_urls": len(both),
        "invalid_metadata_rows": invalid,
        "days": rows,
        "scope": "Saved RSS snapshots only, publication date in Vietnam, earliest observed date per URL; not all publisher output, not accident-only, not sitemap candidates.",
    }
    (out / "bilingual_summary.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
