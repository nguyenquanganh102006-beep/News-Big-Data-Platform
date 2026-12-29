"""Build a reversible article-only English RSS snapshot for review.

Comments keep their raw URL/fragment in a separate archive and never compete
with article versions for the same canonical article URL. Bronze is untouched.
"""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from scripts.maintenance.crawl_english_sources import is_comment_entry
from news_platform.common.bronze_layout import original_path, source_files
from news_platform.common.local_files import table_paths
from news_platform.common.local_orc import read_frame, write_frame
from news_platform.classification.prefilter import screen_article
from news_platform.preprocessing.utils import dedup_normalize_article_url, dedup_make_article_key


def build_snapshot(rss_dir, output):
    output.mkdir(parents=True, exist_ok=False)
    records = {}
    comments = []
    raw_rows = 0
    files = []
    paths = (
        source_files(rss_dir.parent.parent, "english/rss")
        if rss_dir.parts[-2:] == ("english", "rss")
        else sorted(table_paths(rss_dir, "*/*"))
    )
    for path in paths:
        domain = original_path(path).stem
        frame = read_frame(path)
        files.append(str(path))
        for raw in frame.iter_rows(named=True):
            raw_rows += 1
            link = raw.get("url") or raw.get("link") or ""
            # Some publishers redirect /comments/feed to their article RSS.
            # The item's own title/URL is evidence; endpoint spelling is not.
            if is_comment_entry({"title": raw.get("title") or "", "link": link}):
                comments.append(
                    {**raw, "quality_reason": "rss_comment_not_article", "snapshot_file": str(path)}
                )
                continue
            source = raw.get("source_domain") or domain
            url = dedup_normalize_article_url(link)
            row = {
                "source": source,
                "language": "en",
                "entry_kind": "article",
                "link": link,
                "normalized_url": url,
                "article_key": dedup_make_article_key(source, url),
                "title": raw.get("title") or "",
                "description": raw.get("description") or "",
                "content": raw.get("content") or "",
                "published_at": str(raw.get("published_at") or ""),
                "categories": raw.get("categories") or [],
                "feed_url": raw.get("feed_url") or "",
            }
            decision = screen_article(
                row["title"],
                row["description"],
                row["content"],
                language="en",
                link=link,
                categories=row["categories"],
            )
            row.update(
                {
                    "prefilter_" + name: getattr(decision, name)
                    for name in ("keep", "status", "reason", "evidence", "version")
                }
            )
            key = source, url
            old = records.get(key)
            if old:
                score = lambda r: (r["prefilter_keep"], len(r["content"]), len(r["description"]))
                if score(old) > score(row):
                    continue
            records[key] = row
    clean = pl.DataFrame(list(records.values()), infer_schema_length=None)
    write_frame(clean, output / "english_articles.orc")
    if comments:
        write_frame(
            pl.DataFrame(comments, infer_schema_length=None), output / "comment_quarantine.orc"
        )
    write_frame(clean.filter(pl.col("prefilter_keep")), output / "english_candidates.orc")
    write_frame(clean.filter(~pl.col("prefilter_keep")), output / "english_no_signal.orc")
    summary = {
        "raw_snapshot_rows": raw_rows,
        "comment_snapshot_rows": len(comments),
        "article_source_urls": clean.height,
        "article_sources": clean["source"].n_unique(),
        "article_only_counts": clean.group_by("prefilter_status").len().to_dicts(),
        "output": str(output),
        "input_files": files,
        "note": "Old comment-only source snapshots may contribute no articles; their corrected feed configuration applies to future crawls.",
    }
    (output / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return clean, summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rss-dir", type=Path, default=ROOT / "data/bronze/english/rss")
    parser.add_argument(
        "--output",
        type=Path,
        default=ROOT
        / "data/silver/prefilter"
        / ("english_clean_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")),
    )
    args = parser.parse_args()
    _, summary = build_snapshot(args.rss_dir, args.output)
    print(
        json.dumps({k: v for k, v in summary.items() if k != "input_files"}, indent=2), flush=True
    )


if __name__ == "__main__":
    main()
