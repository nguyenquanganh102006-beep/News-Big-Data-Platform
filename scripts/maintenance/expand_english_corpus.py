"""Broad English publisher survey. All publishers, all verified feeds, sitemap traversal.

Limits bound a survey, not a claim of exhaustive historical website coverage.
--bodies-per-domain bounds fresh body requests; every cap is saved in the report.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import gzip
from io import BytesIO
import json
from pathlib import Path
import re
import unicodedata
from urllib.parse import urljoin, urlsplit, urlunsplit, parse_qsl, urlencode
import xml.etree.ElementTree as ET

from bs4 import BeautifulSoup
from langdetect import detect_langs, DetectorFactory
import polars as pl

from scripts.maintenance.crawl_english_sources import (
    ARTIFACTS,
    BRONZE,
    REGISTRY,
    SEEDS,
    fetch,
    hostname,
    safe_url,
    parse_feed,
    english_feed,
    extract_body,
    atomic_json,
    remove_empty_staging,
    now,
    stamp,
)

DetectorFactory.seed = 0
from news_platform.common.bronze_layout import metadata_path, publish
from news_platform.common.local_files import input_path_for, table_paths
from news_platform.common.local_orc import read_frame, write_frame


def normalize_url(url):
    try:
        if not safe_url(url):
            return None
        p = urlsplit(url)
    except ValueError:
        return None
    query = urlencode(
        [
            (k, v)
            for k, v in parse_qsl(p.query, keep_blank_values=True)
            if not k.startswith("utm_") and k not in ("fbclid", "gclid", "ref")
        ]
    )
    return urlunsplit((p.scheme, p.netloc.lower(), p.path, query, ""))


def plausible_article(url):
    path = urlsplit(url).path.lower()
    if re.search(r"\.(jpg|png|gif|webp|mp4|pdf|xml|gz|rss|css|js)$", path):
        return False
    if re.search(
        r"/(tag|tags|category|author|search|privacy|terms|contact|subscribe|login)(/|$)", path
    ):
        return False
    tail = path.rstrip("/").split("/")[-1]
    return bool(len(tail) > 22 and (tail.count("-") >= 3 or re.search(r"\d{5,}", tail)))


def xml_records(data):
    if data[:2] == b"\x1f\x8b":
        with gzip.GzipFile(fileobj=BytesIO(data)) as f:
            data = f.read(4_000_001)
        if len(data) > 4_000_000:
            raise ValueError("compressed sitemap exceeds limit")
    root = ET.fromstring(data)
    kind = root.tag.split("}")[-1]
    if kind not in ("sitemapindex", "urlset"):
        return None, []
    rows = []
    for child in root:
        fields = {v.tag.split("}")[-1]: (v.text or "").strip() for v in child}
        if fields.get("loc"):
            rows.append(fields)
    return kind, rows


def parse_time(text):
    if not isinstance(text, str) or not text.strip():
        return None
    try:
        value = datetime.fromisoformat(text.replace("Z", "+00:00"))
        return (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )
    except (ValueError, TypeError):
        return None


def publication_time(soup):
    for selector in (
        'meta[property="article:published_time"]',
        'meta[name="datePublished"]',
        'meta[name="pubdate"]',
        'meta[name="date"]',
        "time[datetime]",
    ):
        node = soup.select_one(selector)
        if node:
            text = node.get("content") or node.get("datetime")
            if parse_time(text):
                return parse_time(text).isoformat()

    def find(v):
        if isinstance(v, dict):
            if parse_time(v.get("datePublished")):
                return parse_time(v["datePublished"]).isoformat()
            for k in ("@graph", "mainEntity"):
                got = find(v.get(k))
                if got:
                    return got
        if isinstance(v, list):
            for item in v:
                got = find(item)
                if got:
                    return got
        return None

    for tag in soup.select('script[type="application/ld+json"]'):
        try:
            got = find(json.loads(tag.string or tag.get_text()))
            if got:
                return got
        except (ValueError, TypeError):
            pass
    return None


def survey(row, destination, args, archived):
    domain = row["domain"]
    directory = destination / domain
    journal = metadata_path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    candidates = {}
    errors = []
    feed_results = []
    sitemap_results = []
    body_results = []
    cutoff = datetime.now(timezone.utc) - timedelta(days=args.days)

    def add(url, method, title="", date=None, date_basis=None):
        url = normalize_url(url)
        if not url or hostname(url) != domain:
            return
        date_value = parse_time(date) if date else None
        if date_value and date_value < cutoff:
            return
        value = candidates.setdefault(
            url,
            {
                "url": url,
                "source_domain": domain,
                "title": title,
                "date": date,
                "date_basis": date_basis,
                "discovery_methods": [],
                "collected_at": now(),
            },
        )
        if method not in value["discovery_methods"]:
            value["discovery_methods"].append(method)
        if title:
            value["title"] = title
        if date and date_basis == "publication_metadata":
            value.update(date=date, date_basis=date_basis)

    # Previously downloaded English bodies and RSS URLs remain part of the catalog.
    for item in archived.get(domain, []):
        add(
            item["url"],
            item["method"],
            item.get("title", ""),
            item.get("date"),
            item.get("date_basis"),
        )
    for feed in row["feeds"]:
        result = fetch(feed["url"])
        data = result.pop("data", None)
        parsed = parse_feed(data, domain) if data else None
        ok, language = english_feed(*parsed) if parsed else (False, {})
        feed_results.append(
            {"url": feed["url"], "status": result["status"], "english": ok, "language": language}
        )
        if ok:
            for e in parsed[1]:
                dt = e.get("published_parsed") or e.get("updated_parsed")
                add(
                    e["link"],
                    "rss",
                    e["title"],
                    datetime(*dt[:6], tzinfo=timezone.utc).isoformat(),
                    "publication_metadata",
                )
    home = fetch("https://" + domain + "/")
    html = home.pop("data", None)
    sections = []
    if html:
        soup = BeautifulSoup(html, "html.parser")
        for tag in soup.select("a[href]"):
            u = urljoin(home["final_url"], tag["href"])
            if hostname(u) != domain:
                continue
            if plausible_article(u):
                add(u, "homepage")
            elif re.search(
                r"/(news|local|crime|traffic|world|national|latest|english|en)(/|$)",
                urlsplit(u).path,
                re.I,
            ):
                sections.append(u)
    else:
        errors.append({"stage": "homepage", **home})
    for url in list(dict.fromkeys(sections))[: args.sections_per_domain]:
        r = fetch(url)
        body = r.pop("data", None)
        if not body:
            errors.append({"stage": "section", **r})
            continue
        for tag in BeautifulSoup(body, "html.parser").select("a[href]"):
            link = urljoin(r["final_url"], tag["href"])
            if plausible_article(link):
                add(link, "section")
    maps = [
        "https://" + domain + p
        for p in ("/sitemap.xml", "/sitemap_index.xml", "/news-sitemap.xml", "/sitemap-news.xml")
    ]
    robots = fetch("https://" + domain + "/robots.txt")
    robot_data = robots.pop("data", None)
    if robot_data:
        declared = re.findall(
            r"^\s*Sitemap:\s*(\S+)", robot_data.decode("utf-8", errors="replace"), re.I | re.M
        )
        maps = declared + maps
    seen = set()
    skipped_old_maps = 0
    map_cap = False
    url_cap = False
    while maps and len(seen) < args.sitemaps_per_domain:
        url = maps.pop(0)
        if url in seen or hostname(url) != domain:
            continue
        seen.add(url)
        r = fetch(url)
        body = r.pop("data", None)
        if not body:
            sitemap_results.append(r)
            continue
        try:
            kind, items = xml_records(body)
        except (ET.ParseError, ValueError, OSError):
            kind, items = None, []
        sitemap_results.append(
            {"url": url, "status": r["status"], "kind": kind, "locations": len(items)}
        )
        if kind == "sitemapindex":
            children = []
            for item in items:
                dt = parse_time(item.get("lastmod"))
                if dt and dt < cutoff:
                    skipped_old_maps += 1
                    continue
                children.append(item)
            children.sort(key=lambda x: x.get("lastmod", ""), reverse=True)
            children.sort(key=lambda x: "news" not in x["loc"].lower())
            maps = [x["loc"] for x in children] + maps
        elif kind == "urlset":
            for item in items:
                if plausible_article(item["loc"]):
                    add(
                        item["loc"],
                        "sitemap",
                        date=item.get("lastmod"),
                        date_basis="sitemap_lastmod",
                    )
                if len(candidates) >= args.urls_per_domain:
                    url_cap = True
                    break
        if url_cap:
            break
    map_cap = bool(maps) and len(seen) >= args.sitemaps_per_domain
    # Validate a bounded, recent-first body sample from every publisher, not just RSS publishers.
    already = {r["url"] for r in archived.get(domain, []) if r.get("has_body")}
    selected = [v for v in candidates.values() if v["url"] not in already]
    selected.sort(
        key=lambda x: (x.get("date") or "", "rss" in x["discovery_methods"]), reverse=True
    )
    for item in selected[: args.bodies_per_domain]:
        r = fetch(item["url"])
        data = r.pop("data", None)
        result = {"url": item["url"], "source_domain": domain, **r, "collected_at": now()}
        if data:
            if hostname(r["final_url"]) != domain:
                result.update(status="redirect_review")
            else:
                text, method = extract_body(data)
                soup = BeautifulSoup(data, "html.parser")
                result.update(
                    content=text,
                    extraction_method=method,
                    published_at=publication_time(soup),
                    title=soup.title.get_text(" ", strip=True) if soup.title else item["title"],
                )
                if text:
                    try:
                        prediction = detect_langs(text[:15000])[0]
                        letters = [c for c in text if c.isalpha()]
                        latin_ratio = sum(
                            "LATIN" in unicodedata.name(c, "") for c in letters
                        ) / max(1, len(letters))
                        result.update(
                            detected_language=prediction.lang,
                            language_probability=round(prediction.prob, 6),
                            latin_letter_ratio=round(latin_ratio, 4),
                            status="english_body"
                            if prediction.lang == "en"
                            and prediction.prob >= 0.90
                            and latin_ratio >= 0.8
                            else "language_review",
                        )
                    except Exception:
                        result.update(status="language_review")
                else:
                    result.update(status="no_usable_body")
        body_results.append(result)
        if len(body_results) % 10 == 0:
            atomic_json(
                journal / "progress.json",
                {
                    "domain": domain,
                    "body_attempts": len(body_results),
                    "candidates": len(candidates),
                    "updated_at": now(),
                },
            )
    if candidates:
        write_frame(
            pl.DataFrame(list(candidates.values()), infer_schema_length=None),
            directory / "discovered.orc",
        )
        publish(directory / "discovered.orc")
    if body_results:
        write_frame(pl.DataFrame(body_results, infer_schema_length=None), directory / "bodies.orc")
        publish(directory / "bodies.orc")
    from collections import Counter

    result = {
        "domain": domain,
        "unique_url_candidates": len(candidates),
        "rss_english_feeds": sum(f["english"] for f in feed_results),
        "body_attempts": len(body_results),
        "body_statuses": dict(Counter(r["status"] for r in body_results)),
        "sitemap_cap_reached": map_cap,
        "url_cap_reached": url_cap,
        "body_cap_reached": len(selected) > args.bodies_per_domain,
        "skipped_older_sitemaps": skipped_old_maps,
        "feed_checks": feed_results,
        "sitemap_checks": sitemap_results,
        "errors": errors,
        "completed_at": now(),
    }
    atomic_json(journal / "summary.json", result)
    remove_empty_staging(directory, destination)
    print(
        domain,
        "URLs",
        len(candidates),
        "English bodies",
        result["body_statuses"].get("english_body", 0),
        flush=True,
    )
    return result


def previous_records():
    grouped = {}

    def add(url, method, title="", date=None, has_body=False):
        u = normalize_url(url)
        if u:
            grouped.setdefault(hostname(u), []).append(
                {
                    "url": u,
                    "method": method,
                    "title": title,
                    "date": date,
                    "date_basis": "publication_metadata" if date else None,
                    "has_body": has_body,
                }
            )

    for u in SEEDS.read_text().splitlines():
        add(u, "original_seed")
    seed_summary = json.loads((ARTIFACTS / "seed_summary.json").read_text())
    for r in read_frame(input_path_for(Path(seed_summary["path"]) / "articles.orc")).iter_rows(
        named=True
    ):
        if r["status"] == "extracted":
            add(r["url"], "prior_verified_body", r.get("title", ""), has_body=True)
    rss = json.loads((ARTIFACTS / "rss_collection.json").read_text())
    for f in table_paths(Path(rss["path"]), "*"):
        for r in read_frame(f).iter_rows(named=True):
            add(r["url"], "prior_rss", r.get("title", ""), r.get("published_at"))
    return grouped


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=365)
    parser.add_argument("--sitemaps-per-domain", type=int, default=24)
    parser.add_argument("--sections-per-domain", type=int, default=6)
    parser.add_argument("--bodies-per-domain", type=int, default=40)
    parser.add_argument("--urls-per-domain", type=int, default=50000)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--resume", type=Path)
    args = parser.parse_args()
    if (
        min(
            args.days,
            args.sitemaps_per_domain,
            args.bodies_per_domain,
            args.urls_per_domain,
            args.workers,
        )
        < 1
    ):
        parser.error("Limits must be positive")
    detect_langs(
        "Police responded to a road crash. Emergency crews helped the injured passengers at the scene."
    )
    registry = json.loads(REGISTRY.read_text(encoding="utf-8"))
    archived = previous_records()
    destination = args.resume or BRONZE / "expanded" / stamp()
    destination.mkdir(parents=True, exist_ok=True)
    journal = metadata_path(destination)
    atomic_json(
        journal / "run_config.json",
        {k: str(v) if isinstance(v, Path) else v for k, v in vars(args).items()},
    )
    results = []
    pending = []
    for row in registry:
        summary = journal / row["domain"] / "summary.json"
        if not summary.exists():
            summary = destination / row["domain"] / "summary.json"
        cached = json.loads(summary.read_text(encoding="utf-8")) if summary.exists() else None
        if cached and "fatal_error" not in cached:
            results.append(cached)
        else:
            pending.append(row)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        jobs = {
            pool.submit(survey, row, destination, args, archived): row["domain"] for row in pending
        }
        for job in as_completed(jobs):
            try:
                results.append(job.result())
            except Exception as e:
                result = {
                    "domain": jobs[job],
                    "fatal_error": repr(e),
                    "unique_url_candidates": 0,
                    "body_statuses": {},
                }
                atomic_json(journal / jobs[job] / "summary.json", result)
                results.append(result)
            atomic_json(
                ARTIFACTS / "expanded_progress.json",
                {
                    "path": str(destination),
                    "completed_sources": len(results),
                    "total_sources": len(registry),
                    "url_candidates": sum(r["unique_url_candidates"] for r in results),
                    "fresh_english_bodies": sum(
                        r["body_statuses"].get("english_body", 0) for r in results
                    ),
                    "updated_at": now(),
                },
            )
    from collections import Counter

    statuses = Counter()
    for r in results:
        statuses.update(r["body_statuses"])
    report = {
        "path": str(destination),
        "completed_at": now(),
        "sources_attempted": len(registry),
        "sources_with_url_candidates": sum(r["unique_url_candidates"] > 0 for r in results),
        "url_candidates": sum(r["unique_url_candidates"] for r in results),
        "sources_with_fresh_english_body": sum(
            r["body_statuses"].get("english_body", 0) > 0 for r in results
        ),
        "fresh_body_statuses": dict(statuses),
        "sitemap_capped_sources": sum(r.get("sitemap_cap_reached", False) for r in results),
        "body_capped_sources": sum(r.get("body_cap_reached", False) for r in results),
        "fatal_errors": sum("fatal_error" in r for r in results),
        "limits": json.loads((journal / "run_config.json").read_text()),
        "sources": sorted(results, key=lambda r: r["domain"]),
    }
    atomic_json(ARTIFACTS / "expanded_report.json", report)
    remove_empty_staging(destination, BRONZE)
    print(json.dumps({k: v for k, v in report.items() if k != "sources"}), flush=True)


if __name__ == "__main__":
    main()
