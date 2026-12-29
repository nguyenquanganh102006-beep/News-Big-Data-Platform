"""Count distinct English RSS URLs by Vietnam publication day across saved runs."""

import csv
from datetime import datetime, timedelta
import json
from pathlib import Path
from zoneinfo import ZoneInfo
import argparse
from scripts.maintenance.crawl_english_sources import ARTIFACTS, BRONZE, atomic_json
from scripts.maintenance.expand_english_corpus import normalize_url
from news_platform.common.bronze_layout import original_path, source_files
from news_platform.common.local_orc import read_frame


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--today", default=datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date().isoformat()
    )
    parser.add_argument("--days", type=int, default=7)
    args = parser.parse_args()
    today = datetime.fromisoformat(args.today).date()
    end = today + timedelta(days=1)
    latest = json.loads((ARTIFACTS / "rss_collection.json").read_text(encoding="utf-8"))
    current = Path(latest["path"]).resolve()
    old = {}
    new = {}
    invalid = []
    tz = ZoneInfo("Asia/Ho_Chi_Minh")
    runs = {}
    for path in source_files(BRONZE.parent, "english/rss"):
        runs.setdefault(original_path(path).parent, []).append(path)
    for run, files in runs.items():
        target = new if run.resolve() == current else old
        for f in files:
            for row in read_frame(f).iter_rows(named=True):
                url = normalize_url(row["url"])
                try:
                    published = datetime.fromisoformat(row["published_at"]).astimezone(tz)
                except (TypeError, ValueError):
                    invalid.append({"url": url, "date": row.get("published_at")})
                    continue
                if not url:
                    continue
                item = {
                    "url": url,
                    "published_at": published.isoformat(),
                    "day": published.date().isoformat(),
                    "source": row["source_domain"],
                }
                if url not in target or item["published_at"] < target[url]["published_at"]:
                    target[url] = item
    merged = dict(old)
    for url, item in new.items():
        if url not in merged or item["published_at"] < merged[url]["published_at"]:
            merged[url] = item
    new_urls = set(new) - set(old)
    rows = []
    for i in range(args.days - 1, -1, -1):
        day = (today - timedelta(days=i)).isoformat()
        items = [v for v in merged.values() if v["day"] == day]
        rows.append(
            {
                "publication_date_vn": day,
                "rss_unique_urls": len(items),
                "latest_run_urls": sum(v["day"] == day for v in new.values()),
                "new_urls_this_run": sum(merged[u]["day"] == day for u in new_urls),
                "sources": len({v["source"] for v in items}),
            }
        )
    out = ARTIFACTS / ("daily_" + today.strftime("%Y%m%d"))
    out.mkdir(parents=True, exist_ok=True)
    with (out / "daily_counts.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    summary = {
        "report_date": args.today,
        "timezone": str(tz),
        "completed_at_utc": latest["completed_at"],
        "latest_run_path": str(current),
        "archive_runs_included": [str(p) for p in sorted(runs)],
        "rss_sources_attempted": len(latest["sources"]),
        "rss_sources_succeeded": sum(r["articles"] > 0 for r in latest["sources"]),
        "sources_with_feed_errors": [r for r in latest["sources"] if r["feed_errors"]],
        "latest_run_records": latest["records"],
        "latest_run_unique_urls": len(new),
        "new_urls_this_run": len(new_urls),
        "previous_unique_urls": len(old),
        "archive_unique_urls": len(merged),
        "invalid_dates": len(invalid),
        "future_day_urls": sum(v["day"] >= end.isoformat() for v in merged.values()),
        "daily_counts": rows,
        "date_basis": "RSS publication metadata; earliest observed pubdate per URL; Asia/Ho_Chi_Minh; partial RSS archive coverage, not all publisher output.",
    }
    atomic_json(out / "summary.json", summary)
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
