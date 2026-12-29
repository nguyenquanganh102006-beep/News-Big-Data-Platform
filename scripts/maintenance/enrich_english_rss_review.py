"""Refresh configured RSS feeds only; match metadata against a fixed audit set.

Never requests article pages. New feed entries are saved separately, so they do
not silently change the denominator of the existing recall review.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from scripts.maintenance.crawl_english_sources import (
    fetch,
    parse_feed,
    is_comment_feed,
    atomic_json,
    REGISTRY,
)
from news_platform.common.local_orc import read_frame
from news_platform.classification.prefilter import screen_article
from news_platform.preprocessing.utils import dedup_normalize_article_url


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--offline", action="store_true", help="Rebuild from saved RSS responses only"
    )
    args = parser.parse_args()
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    feeds_dir = out / "feeds"
    feeds_dir.mkdir(exist_ok=True)
    registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    sources = [r for r in registry if r["status"] == "verified_english"]
    jobs = []
    for i in range(max(len(r["feeds"]) for r in sources)):
        jobs.extend((r["domain"], r["feeds"][i]["url"]) for r in sources if len(r["feeds"]) > i)

    def collect(job):
        domain, url = job
        path = feeds_dir / (hashlib.sha256((domain + "\n" + url).encode()).hexdigest() + ".json")
        if path.exists():
            cached = json.loads(path.read_text(encoding="utf-8"))
            cached["_cache_hit"] = True
            return cached
        if args.offline:
            raise FileNotFoundError("RSS cache missing: " + str(path))
        if is_comment_feed(url):
            return {"source": domain, "url": url, "status": "excluded_comment_feed", "entries": []}
        response = fetch(url)
        data = response.pop("data", None)
        parsed = parse_feed(data, domain) if data else None
        entries = []
        if parsed:
            for entry in parsed[1]:
                tags = entry.get("tags") or []
                dt = entry.get("published_parsed") or entry.get("updated_parsed")
                entries.append(
                    {
                        "url": entry["link"],
                        "title": entry["title"],
                        "description": entry.get("summary") or "",
                        "published_at": datetime(*dt[:6], tzinfo=timezone.utc).isoformat(),
                        "content": (entry.get("content") or [{}])[0].get("value", ""),
                        "categories": list(
                            dict.fromkeys(
                                tag["term"]
                                for tag in tags
                                if isinstance(tag, dict)
                                and isinstance(tag.get("term"), str)
                                and tag["term"]
                            )
                        ),
                        "source": domain,
                        "feed_url": url,
                    }
                )
        result = {
            "source": domain,
            "url": url,
            "status": "rss_ok" if parsed else response["status"] if not data else "invalid_feed",
            "response": response,
            "entries": entries,
        }
        atomic_json(path, result)
        return result

    results = []
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [pool.submit(collect, job) for job in jobs]
        for future in as_completed(futures):
            results.append(future.result())
            if len(results) % 25 == 0:
                print(f"RSS feeds {len(results)}/{len(jobs)}; article-page requests: 0", flush=True)
    metadata = {}
    for result in results:
        for entry in result["entries"]:
            key = entry["source"], dedup_normalize_article_url(entry["url"])
            if key in metadata:
                entry = dict(
                    entry,
                    categories=list(
                        dict.fromkeys(metadata[key]["categories"] + entry["categories"])
                    ),
                )
            metadata[key] = entry
    frame = read_frame(args.input)
    rows = []
    matched = 0
    new_signals = 0
    original_keys = set()
    for row in frame.iter_rows(named=True):
        key = row["source"], row["normalized_url"]
        original_keys.add(key)
        entry = metadata.get(key)
        before = row["prefilter_keep"]
        original_categories = row.get("categories") or []
        if isinstance(original_categories, str):
            original_categories = [original_categories]
        categories = list(
            dict.fromkeys(original_categories + (entry["categories"] if entry else []))
        )
        d = screen_article(
            row["title"],
            row["description"],
            row["content"],
            language="en",
            link=row["link"],
            categories=categories,
        )
        refreshed = (
            screen_article(
                entry["title"],
                entry["description"],
                entry["content"],
                language="en",
                link=entry["url"],
                categories=categories,
            )
            if entry
            else None
        )
        after = d.keep or bool(refreshed and refreshed.keep)
        row.update(
            categories=categories,
            rss_categories=categories,
            rss_refresh_matched=entry is not None,
            rss_refreshed_title=entry["title"] if entry else "",
            rss_refreshed_description=entry["description"] if entry else "",
            rss_refreshed_content=entry["content"] if entry else "",
            rss_before_keep=before,
            rss_after_keep=after,
            rss_additional_evidence=(d.evidence + " | " + refreshed.evidence)
            if refreshed
            else d.evidence,
        )
        matched += int(entry is not None)
        new_signals += int(after and not before)
        rows.append(row)
    enriched = pl.DataFrame(rows, infer_schema_length=None)
    enriched.write_parquet(out / "rss_enriched_fixed_population.parquet")
    enriched.filter(~pl.col("rss_before_keep") & pl.col("rss_after_keep")).write_parquet(
        out / "new_rss_signals.parquet"
    )
    additional = [entry for key, entry in metadata.items() if key not in original_keys]
    if additional:
        pl.DataFrame(additional, infer_schema_length=None).write_parquet(
            out / "additional_rss_entries.parquet"
        )
    report = {
        "mode": "RSS feeds only",
        "completed_at_utc": datetime.now(timezone.utc).isoformat(),
        "configured_sources": len(sources),
        "configured_feed_jobs": len(jobs),
        "feed_requests": sum(not r.get("_cache_hit", False) for r in results),
        "feeds_read_from_cache": sum(bool(r.get("_cache_hit")) for r in results),
        "article_page_requests": 0,
        "successful_feeds": sum(r["status"] == "rss_ok" for r in results),
        "fixed_audit_population": frame.height,
        "existing_articles_matched": matched,
        "additional_rss_entries_saved_separately": len(additional),
        "newly_retained_existing_articles": new_signals,
        "feed_errors": [
            dict(source=r["source"], url=r["url"], status=r["status"])
            for r in results
            if r["status"] != "rss_ok"
        ],
    }
    atomic_json(out / "summary.json", report)
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
