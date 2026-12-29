"""Separate English Bronze collector: seed URLs, verified RSS audit, and feed polling.

Run with .venv/Scripts/python.exe -m scripts.maintenance.crawl_english_sources --seeds --audit-rss
Then use --rss for one feed collection, or --watch for RSS polling every 300s.
No data from this collector enters the Vietnamese classifier or Gold.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import hashlib
import ipaddress
import json
from pathlib import Path
import re
import sys
import threading
import time
from urllib.parse import urljoin, urlsplit, parse_qs

from bs4 import BeautifulSoup
import feedparser
import polars as pl
import requests
from langdetect import detect_langs, DetectorFactory

DetectorFactory.seed = 0

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from news_platform.common.bronze_layout import metadata_path, publish
from news_platform.common.local_orc import write_frame
from news_platform.preprocessing.article_normalization import configured_language

SEEDS = ROOT / "src/news_platform/config/english_crawl_seeds.txt"
REGISTRY = ROOT / "src/news_platform/config/english_publisher_feeds.json"
ARTIFACTS = ROOT / "data_artifacts/english_crawl"
BRONZE = ROOT / "data/bronze/english"
HOST_LOCKS = {}
LOCK = threading.Lock()
MAX_BYTES = 4_000_000


def now():
    return datetime.now(timezone.utc).isoformat()


def stamp():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def atomic_json(path, value):
    from news_platform.common.config import atomic_json as save

    save(path, value)


def remove_empty_staging(directory, bronze):
    """Retain any legacy files or unfinished writes from other workers."""
    while bronze in directory.parents or directory == bronze:
        if directory.name == "bronze":
            break
        try:
            directory.rmdir()
        except OSError:
            break
        directory = directory.parent


def hostname(url):
    return (urlsplit(url).hostname or "").lower().removeprefix("www.")


def safe_url(url):
    p = urlsplit(url)
    host = p.hostname or ""
    if (
        p.scheme not in ("http", "https")
        or p.username
        or p.password
        or p.port not in (None, 80, 443)
    ):
        return False
    if not host or host == "localhost" or host.endswith((".local", ".internal")):
        return False
    try:
        return ipaddress.ip_address(host).is_global
    except ValueError:
        return True


def fetch(
    url, max_bytes=MAX_BYTES, user_agent="Mozilla/5.0 (compatible; NewsPlatform English collector)"
):
    """Bounded download, verified TLS, same-host throttling and redirect checks."""
    start = time.monotonic()
    origin = url
    try:
        for _ in range(5):
            if not safe_url(url):
                return {"status": "unsafe_url", "url": origin, "final_url": url}
            with LOCK:
                host_lock = HOST_LOCKS.setdefault(hostname(url), threading.Lock())
            with host_lock:
                with requests.get(
                    url,
                    timeout=(4, 12),
                    stream=True,
                    allow_redirects=False,
                    headers={"User-Agent": user_agent},
                ) as r:
                    if r.status_code in (301, 302, 303, 307, 308):
                        url = urljoin(url, r.headers.get("Location", ""))
                        continue
                    result = {
                        "url": origin,
                        "final_url": url,
                        "http_status": r.status_code,
                        "content_type": r.headers.get("Content-Type", ""),
                        "checked_at": now(),
                    }
                    if r.status_code != 200:
                        return dict(result, status="http_error")
                    body = bytearray()
                    for chunk in r.iter_content(65536):
                        body.extend(chunk)
                        if len(body) > max_bytes:
                            return dict(result, status="too_large")
                    time.sleep(0.15)
                    return dict(
                        result,
                        status="ok",
                        data=bytes(body),
                        seconds=round(time.monotonic() - start, 2),
                    )
        return {"url": origin, "final_url": url, "status": "redirect_limit"}
    except requests.RequestException as e:
        return {
            "url": origin,
            "final_url": url,
            "status": "network_error",
            "error": str(e)[:350],
            "checked_at": now(),
        }


def extract_body(html):
    soup = BeautifulSoup(html, "html.parser")

    def json_body(v):
        if isinstance(v, dict):
            body = v.get("articleBody")
            if isinstance(body, str) and len(body) >= 300:
                return BeautifulSoup(body, "html.parser").get_text(" ", strip=True)
            for key in ("@graph", "mainEntity"):
                found = json_body(v.get(key))
                if found:
                    return found
        if isinstance(v, list):
            for item in v:
                found = json_body(item)
                if found:
                    return found
        return None

    for tag in soup.select('script[type="application/ld+json"]'):
        try:
            body = json_body(json.loads(tag.string or tag.get_text()))
            if body:
                return body, "jsonld"
        except (ValueError, TypeError):
            pass
    for selector in (
        '[itemprop="articleBody"]',
        ".article-body",
        ".article__body",
        ".entry-content",
        ".story-body",
        ".article-content",
        ".content-body",
        "article",
    ):
        for node in soup.select(selector):
            clone = BeautifulSoup(str(node), "html.parser")
            for tag in clone.select(
                "script,style,nav,aside,footer,form,.related,.advertisement,.ads"
            ):
                tag.decompose()
            body = "\n".join(
                p.get_text(" ", strip=True) for p in clone.select("p") if p.get_text(strip=True)
            )
            if len(body) >= 300:
                return body, "article_container"
    return None, None


def collect_seeds():
    urls = SEEDS.read_text(encoding="utf-8").splitlines()
    run = stamp()
    path = BRONZE / "seeds" / run
    path.mkdir(parents=True)

    def collect(url):
        row = fetch(url)
        data = row.pop("data", None)
        row.update(domain=hostname(url), language_scope="en", language="en", collected_at=now())
        if data:
            body, method = extract_body(data)
            soup = BeautifulSoup(data, "html.parser")
            row.update(
                title=soup.title.get_text(" ", strip=True) if soup.title else "",
                content=body,
                extraction_method=method,
                status="extracted" if body else "no_usable_body",
            )
            if hostname(row["final_url"]) != hostname(url):
                row.update(
                    status="redirect_review",
                    reason="Redirected to another publisher; body retained for review.",
                )
        # Each result, including failure, is durable before the whole run ends.
        journal = metadata_path(path)
        atomic_json(journal / (hashlib.sha256(url.encode()).hexdigest() + ".json"), row)
        return row

    with ThreadPoolExecutor(max_workers=12) as pool:
        results = []
        for job in as_completed([pool.submit(collect, u) for u in urls]):
            results.append(job.result())
            if len(results) % 50 == 0:
                print("English seeds", len(results), "/", len(urls), flush=True)
    write_frame(pl.DataFrame(results, infer_schema_length=None), path / "articles.orc")
    articles = publish(path / "articles.orc")
    remove_empty_staging(path, BRONZE)
    from collections import Counter

    summary = {
        "completed_at": now(),
        "input_urls": len(urls),
        "results": len(results),
        "statuses": dict(Counter(r["status"] for r in results)),
        "path": str(path),
        "articles_path": str(articles),
    }
    atomic_json(ARTIFACTS / "seed_summary.json", summary)
    print(json.dumps(summary), flush=True)


def feed_candidates(html, base):
    soup = BeautifulSoup(html, "html.parser")
    urls = []
    for tag in soup.select("link[href],a[href]"):
        href = urljoin(base, tag["href"])
        if is_comment_feed(href):
            continue
        is_feed = "rss" in tag.get("type", "") or "atom" in tag.get("type", "")
        if not is_feed and not re.search(
            r"/rss(?:/|$)|/feeds?(?:/|$)|\.rss(?:$|\?)|feed\.xml|rss\.xml", href, re.I
        ):
            continue
        if (
            hostname(href) == hostname(base)
            or hostname(href).endswith("." + hostname(base))
            or is_feed
            or hostname(href) in ("feeds.feedburner.com", "feeds.bbci.co.uk", "feeds.npr.org")
        ):
            urls.append(href)
    return list(dict.fromkeys(urls))


def is_comment_feed(url):
    parts = urlsplit(url)
    return bool(
        re.search(r"/(?:comments?|responses?)(?:/|$)", parts.path, re.I)
        or parse_qs(parts.query).get("feed", [""])[0] in ("comments-rss2", "comments-atom")
    )


def is_comment_entry(entry):
    parts = urlsplit(entry.get("link", ""))
    return (
        bool(re.match(r"^comment on\s", entry.get("title", ""), re.I))
        or bool(re.match(r"(?:comment|reply)-?\d+", parts.fragment, re.I))
        or "replytocom" in parse_qs(parts.query)
    )


def parse_feed(data, domain):
    f = feedparser.parse(data)
    if not f.get("version") or not f.entries:
        return None
    entries = [
        e
        for e in f.entries
        if not is_comment_entry(e)
        and hostname(e.get("link", "")) == domain
        and e.get("title")
        and (e.get("published_parsed") or e.get("updated_parsed"))
    ]
    if not entries:
        return None
    return f, entries


def english_feed(f, entries):
    text = " ".join(
        BeautifulSoup(e.get("title", "") + " " + e.get("summary", ""), "html.parser").get_text(
            " ", strip=True
        )
        for e in entries[:15]
    )[:12000]
    declared = (f.feed.get("language") or "").lower()
    if len(text) < 100:
        return declared.startswith("en"), {
            "declared": declared,
            "method": "short_feed_language_tag",
        }
    try:
        prediction = detect_langs(text)[0]
        return prediction.lang == "en" and prediction.prob >= 0.90, {
            "declared": declared,
            "detected": prediction.lang,
            "probability": round(prediction.prob, 6),
            "method": "title_and_summary_detection",
        }
    except Exception:
        return False, {"method": "language_unverified", "declared": declared}


def validate_english_feeds():
    # langdetect lazily loads global profiles; load once before worker threads.
    detect_langs(
        "Police responded to a road crash. Emergency crews helped the injured passengers at the scene."
    )
    rows = json.loads(REGISTRY.read_text(encoding="utf-8"))
    jobs = []
    for row in rows:
        feeds = {f["url"]: f for f in row["feeds"] + row.get("excluded_feeds", [])}
        jobs.extend((row["domain"], feed) for feed in feeds.values())

    def validate(job):
        domain, feed = job
        r = fetch(feed["url"])
        data = r.pop("data", None)
        parsed = parse_feed(data, domain) if data else None
        ok, language = (
            english_feed(*parsed)
            if parsed
            else (False, {"method": "fetch_or_parse_failed", "status": r["status"]})
        )
        return domain, dict(feed, english_verified=ok, language_check=language, validated_at=now())

    grouped = {row["domain"]: [] for row in rows}
    with ThreadPoolExecutor(max_workers=16) as pool:
        for domain, feed in pool.map(validate, jobs):
            grouped[domain].append(feed)
    for row in rows:
        all_feeds = grouped[row["domain"]]
        row["excluded_feeds"] = [f for f in all_feeds if not f["english_verified"]]
        row["feeds"] = [f for f in all_feeds if f["english_verified"]]
        row["status"] = (
            "verified_english"
            if row["feeds"]
            else "language_unverified"
            if all_feeds
            else "unverified"
        )
        if row["status"] == "verified_english":
            row["language"] = "en"
    atomic_json(REGISTRY, rows)
    atomic_json(
        ARTIFACTS / "rss_summary.json",
        {
            "domains": len(rows),
            "verified_domains": sum(bool(r["feeds"]) for r in rows),
            "verified_feeds": sum(len(r["feeds"]) for r in rows),
            "excluded_feeds": sum(len(r.get("excluded_feeds", [])) for r in rows),
            "checked_at": now(),
        },
    )


def audit_rss():
    domains = sorted({hostname(u) for u in SEEDS.read_text().splitlines()})
    directory = ARTIFACTS / "rss_audit"
    directory.mkdir(parents=True, exist_ok=True)

    def audit(domain):
        tested = []
        found = []
        queue = ["https://" + domain + p for p in ("/", "/feed/", "/rss", "/rss.xml", "/feed.xml")]
        seen = set()
        signatures = set()
        while queue and len(tested) < 14:
            url = queue.pop(0)
            if url in seen:
                continue
            seen.add(url)
            r = fetch(url)
            data = r.pop("data", None)
            tested.append({k: v for k, v in r.items() if k != "data"})
            if not data:
                continue
            parsed = parse_feed(data, domain)
            if parsed:
                f, entries = parsed
                signature = tuple(e["link"] for e in entries[:5])
                if signature in signatures:
                    continue
                signatures.add(signature)
                found.append(
                    {
                        "url": url,
                        "final_url": r["final_url"],
                        "title": f.feed.get("title", ""),
                        "language": f.feed.get("language"),
                        "entries": len(entries),
                        "sample_links": [e["link"] for e in entries[:3]],
                        "checked_at": now(),
                    }
                )
            else:
                candidates = feed_candidates(data, r["final_url"])
                # Local/city/news feeds are useful; do not exhaust every category.
                candidates.sort(
                    key=lambda u: (not bool(re.search("local|news|traffic|crash", u, re.I)), u)
                )
                queue = candidates[:9] + queue
        row = {
            "domain": domain,
            "status": "verified" if found else "unverified",
            "feeds": found,
            "tested": tested,
            "checked_at": now(),
        }
        atomic_json(directory / (domain + ".json"), row)
        print("English RSS", domain, len(found), flush=True)
        return row

    with ThreadPoolExecutor(max_workers=16) as pool:
        rows = list(pool.map(audit, domains))
    atomic_json(REGISTRY, rows)
    atomic_json(
        ARTIFACTS / "rss_summary.json",
        {
            "domains": len(rows),
            "verified_domains": sum(bool(r["feeds"]) for r in rows),
            "verified_feeds": sum(len(r["feeds"]) for r in rows),
            "checked_at": now(),
        },
    )


def collect_rss(retry_failed=False):
    registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    run = stamp()
    previous = (
        json.loads((ARTIFACTS / "rss_collection.json").read_text(encoding="utf-8"))
        if retry_failed
        else None
    )
    failed = (
        {r["domain"] for r in previous["sources"] if not r["articles"] and r["feed_errors"]}
        if previous
        else None
    )
    destination = Path(previous["path"]) if previous else BRONZE / "rss" / run
    destination.mkdir(parents=True, exist_ok=True)

    def collect(row):
        articles = {}
        errors = []
        language = configured_language(row["language"])
        for feed in row["feeds"]:
            if is_comment_feed(feed["url"]):
                errors.append(dict(url=feed["url"], status="excluded_comment_feed"))
                continue
            r = fetch(feed["url"])
            data = r.pop("data", None)
            parsed = parse_feed(data, row["domain"]) if data else None
            if not parsed:
                errors.append(dict(url=feed["url"], status="invalid_feed" if data else r["status"]))
                continue
            for entry in parsed[1]:
                dt = entry.get("published_parsed") or entry.get("updated_parsed")
                articles[entry["link"]] = {
                    "url": entry["link"],
                    "title": entry["title"],
                    "description": entry.get("summary", ""),
                    "published_at": datetime(*dt[:6], tzinfo=timezone.utc).isoformat(),
                    "source_domain": row["domain"],
                    "feed_url": feed["url"],
                    "collected_at": now(),
                    "language_scope": "en",
                    "language": language,
                    "entry_kind": "article",
                    "categories": list(
                        dict.fromkeys(
                            tag.get("term", "")
                            for tag in entry.get("tags", [])
                            if isinstance(tag, dict)
                            and isinstance(tag.get("term"), str)
                            and tag.get("term")
                        )
                    ),
                    "content": (entry.get("content") or [{}])[0].get("value", ""),
                }
        result = {"domain": row["domain"], "articles": len(articles), "feed_errors": errors}
        if articles:
            path = destination / (row["domain"] + ".orc")
            write_frame(pl.DataFrame(list(articles.values()), infer_schema_length=None), path)
            result["path"] = str(publish(path))
        return result

    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(
            pool.map(
                collect,
                [
                    r
                    for r in registry
                    if r["status"] == "verified_english"
                    and (failed is None or r["domain"] in failed)
                ],
            )
        )
    if previous:
        merged = {r["domain"]: r for r in previous["sources"]}
        merged.update({r["domain"]: r for r in results})
        results = list(merged.values())
    summary = {
        "completed_at": now(),
        "sources": results,
        "records": sum(r["articles"] for r in results),
        "path": str(destination),
    }
    atomic_json(ARTIFACTS / "rss_collection.json", summary)
    remove_empty_staging(destination, BRONZE)
    print(json.dumps(summary), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("seeds", "audit-rss", "validate-english", "rss", "retry-failed-rss", "watch"):
        parser.add_argument("--" + flag, action="store_true")
    args = parser.parse_args()
    if not any(vars(args).values()):
        parser.error("Choose --seeds, --audit-rss, --rss or --watch")
    if args.seeds:
        collect_seeds()
    if args.audit_rss:
        audit_rss()
    if args.audit_rss or args.validate_english:
        validate_english_feeds()
    if args.rss:
        collect_rss()
    if args.retry_failed_rss:
        collect_rss(retry_failed=True)
    if args.watch:
        while True:
            collect_rss()
            time.sleep(300)
