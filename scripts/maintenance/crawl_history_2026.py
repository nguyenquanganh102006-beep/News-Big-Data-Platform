"""Resumable public sitemap/RSS backfill. URL discovery is not article coverage.

Each publisher has an independent SQLite frontier and immutable Bronze shards.
No sitemap/page-count cutoff; STOP file allows a checkpointed interruption.
Publication dates come from RSS/news metadata or the page, never sitemap lastmod.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone
import gzip
from io import BytesIO
import json
import re
import sqlite3
import time
from urllib.parse import urljoin
from urllib.robotparser import RobotFileParser
import xml.etree.ElementTree as ET
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
import feedparser
import polars as pl

from scripts.maintenance.crawl_english_sources import (
    ROOT,
    fetch,
    hostname,
    atomic_json,
    now,
    extract_body,
)
from scripts.maintenance.expand_english_corpus import normalize_url, plausible_article
from news_platform.common.local_orc import write_frame
from news_platform.common.bronze_layout import metadata_path, publish
from news_platform.preprocessing.history_urls import invalid_history_url

HOME = ROOT / "data_artifacts/history_2026"
BRONZE = ROOT / "data/bronze/history_2026"
UA = "NewsPlatformHistory"
PARSER_VERSION = "article-loc-news-v2"


def sources():
    result = {}
    for filename, language in [
        ("publisher_feeds.json", "vi"),
        ("english_publisher_feeds.json", "en"),
    ]:
        for row in json.loads(
            (ROOT / "src/news_platform/config" / filename).read_text(encoding="utf-8")
        ):
            if row.get("status") in ("alias", "foreign_language"):
                continue
            domain = row["domain"]
            if domain in result:
                continue
            result[domain] = dict(
                domain=domain,
                language=language,
                source=row.get("source") or domain,
                feeds=[f if isinstance(f, str) else f["url"] for f in row.get("feeds", [])],
            )
    # Start both language groups immediately, even when the first VN archive is huge.
    vi = [row for row in result.values() if row["language"] == "vi"]
    en = [row for row in result.values() if row["language"] == "en"]
    ordered = []
    for index in range(max(len(vi), len(en))):
        if index < len(vi):
            ordered.append(vi[index])
        if index < len(en):
            ordered.append(en[index])
    return ordered


def year2026(value):
    try:
        date = datetime.fromisoformat(value.replace("Z", "+00:00"))
        # Do not silently invent a timezone for a timestamp without one.
        if date.year != 2026:
            return False
        if date.tzinfo is not None:
            return date <= datetime.now(timezone.utc)
        return date.date() <= datetime.now(ZoneInfo("Asia/Saigon")).date()
    except (ValueError, TypeError, AttributeError):
        return False


def publication_time(soup):
    """Read original publication metadata without turning a date into crawl time."""
    for selector in (
        'meta[property="article:published_time"]',
        'meta[name="datePublished"]',
        'meta[name="pubdate"]',
        'meta[name="date"]',
        "time[datetime]",
    ):
        node = soup.select_one(selector)
        if node:
            value = node.get("content") or node.get("datetime")
            if value:
                try:
                    datetime.fromisoformat(value.replace("Z", "+00:00"))
                    return value
                except ValueError:
                    pass

    def find(value):
        if isinstance(value, dict):
            if value.get("datePublished"):
                return value["datePublished"]
            for key in ("@graph", "mainEntity"):
                found = find(value.get(key))
                if found:
                    return found
        if isinstance(value, list):
            for child in value:
                found = find(child)
                if found:
                    return found
        return None

    for tag in soup.select('script[type="application/ld+json"]'):
        try:
            value = find(json.loads(tag.string or tag.get_text()))
            if isinstance(value, str):
                return value
        except (ValueError, TypeError):
            pass
    return None


def sitemap(data):
    if data[:2] == b"\x1f\x8b":
        with gzip.GzipFile(fileobj=BytesIO(data)) as file:
            data = file.read(32_000_001)
    if len(data) > 32_000_000:
        raise ValueError("sitemap exceeds 32MB safety limit; coverage incomplete")
    root = ET.fromstring(data)
    kind = root.tag.split("}")[-1]
    if kind not in ("sitemapindex", "urlset"):
        raise ValueError("not a sitemap")
    for child in root:
        # image:loc/video:loc are enclosures, never the article's direct <loc>.
        values = {v.tag.split("}")[-1]: (v.text or "").strip() for v in child}
        for node in child:
            if node.tag.split("}")[-1] == "news":
                for field in node:
                    name = field.tag.split("}")[-1]
                    if name in ("publication_date", "title"):
                        values[name] = (field.text or "").strip()
        if values.get("loc"):
            yield kind, values


def open_frontier(folder, domain):
    folder.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(folder / "frontier.sqlite")
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""CREATE TABLE IF NOT EXISTS frontier(url TEXT PRIMARY KEY,kind TEXT,status TEXT DEFAULT 'pending',error TEXT);
        CREATE TABLE IF NOT EXISTS articles(url TEXT PRIMARY KEY,payload TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS collector_meta(key TEXT PRIMARY KEY,value TEXT);
        CREATE TABLE IF NOT EXISTS invalid_articles(url TEXT PRIMARY KEY,reason TEXT);
        CREATE INDEX IF NOT EXISTS frontier_work ON frontier(status,kind);
        UPDATE frontier SET status='pending' WHERE status='working';""")
    if "attempts" not in {row[1] for row in db.execute("PRAGMA table_info(frontier)")}:
        db.execute("ALTER TABLE frontier ADD COLUMN attempts INTEGER DEFAULT 0")
    if "valid_article" not in {row[1] for row in db.execute("PRAGMA table_info(articles)")}:
        db.execute("ALTER TABLE articles ADD COLUMN valid_article INTEGER DEFAULT 1")
    version = db.execute("SELECT value FROM collector_meta WHERE key='parser_version'").fetchone()
    if not version or version[0] != PARSER_VERSION:
        invalid = [
            (url, reason)
            for (url,) in db.execute("SELECT url FROM articles").fetchall()
            if (reason := invalid_history_url(url, domain))
        ]
        db.executemany("INSERT OR REPLACE INTO invalid_articles VALUES (?,?)", invalid)
        db.execute(
            "UPDATE articles SET valid_article=0 WHERE url IN (SELECT url FROM invalid_articles)"
        )
        db.execute("UPDATE frontier SET status='pending' WHERE kind='map' AND status='ok'")
        db.execute(
            "INSERT OR REPLACE INTO collector_meta VALUES ('parser_version',?)", (PARSER_VERSION,)
        )
    db.execute(
        "UPDATE frontier SET status='pending' WHERE kind='map' AND status='too_large' AND attempts=0"
    )
    db.commit()
    return db


def crawl(source):
    domain = source["domain"]
    folder = HOME / domain
    folder.mkdir(parents=True, exist_ok=True)
    output = BRONZE / domain
    output.mkdir(parents=True, exist_ok=True)
    db = open_frontier(folder, domain)

    def add(url, kind):
        url = normalize_url(url)
        if url and hostname(url) == domain:
            db.execute("INSERT OR IGNORE INTO frontier(url,kind) VALUES (?,?)", (url, kind))

    def store(row):
        if (
            not row.get("title")
            or not year2026(row.get("pub_date"))
            or invalid_history_url(row.get("link"), domain)
        ):
            return
        row.update(
            source=source["source"],
            source_domain=domain,
            language=source["language"],
            collected_at=now(),
            parser_version=PARSER_VERSION,
        )
        db.execute(
            "INSERT OR IGNORE INTO articles(url,payload,valid_article) VALUES (?,?,1)",
            (row["link"], json.dumps(row, ensure_ascii=False)),
        )

    robots = fetch("https://" + domain + "/robots.txt", user_agent=UA)
    robot = RobotFileParser()
    if robots.get("http_status") == 404:
        robot.parse([])
    elif robots.get("status") == "ok":
        robot.parse(robots["data"].decode("utf-8", errors="replace").splitlines())
    else:
        result = dict(
            domain=domain,
            status="robots_unavailable",
            response={k: v for k, v in robots.items() if k != "data"},
            updated_at=now(),
        )
        atomic_json(folder / "progress.json", result)
        db.close()
        return result
    for line in robots.get("data", b"").decode("utf-8", errors="replace").splitlines():
        if line.lower().startswith("sitemap:"):
            add(line.split(":", 1)[1].strip(), "map")
    for path in (
        "/sitemap.xml",
        "/sitemap_index.xml",
        "/sitemap-index.xml",
        "/news-sitemap.xml",
        "/wp-sitemap.xml",
        "/sitemap-news.xml",
    ):
        add("https://" + domain + path, "map")
    for feed in source["feeds"]:
        add(feed, "feed")
    add("https://" + domain + "/", "home")
    db.commit()

    def progress(status="running"):
        counts = dict(db.execute("SELECT status,count(*) FROM frontier GROUP BY status"))
        result = dict(
            domain=domain,
            language=source["language"],
            status=status,
            frontier=counts,
            articles_2026=db.execute(
                "SELECT count(*) FROM articles WHERE valid_article=1"
            ).fetchone()[0],
            invalid_resources_retained=db.execute(
                "SELECT count(*) FROM invalid_articles"
            ).fetchone()[0],
            parser_version=PARSER_VERSION,
            updated_at=now(),
        )
        atomic_json(folder / "progress.json", result)
        return result

    count = 0
    quantum_started = time.monotonic()
    try:
        # A scheduling quantum, not a coverage cutoff: pending work is resubmitted
        # behind other publishers so one huge archive cannot starve all English sources.
        while (
            count < 100 and time.monotonic() - quantum_started < 90 and not (HOME / "STOP").exists()
        ):
            item = None
            for work_kind in ("home", "feed", "map", "article"):
                item = db.execute(
                    "SELECT url,kind FROM frontier WHERE status='pending' AND kind=? LIMIT 1",
                    (work_kind,),
                ).fetchone()
                if item:
                    break
            if not item:
                break
            url, kind = item
            if not robot.can_fetch(UA, url):
                db.execute("UPDATE frontier SET status='robots_denied' WHERE url=?", (url,))
                db.commit()
                continue
            db.execute("UPDATE frontier SET status='working' WHERE url=?", (url,))
            db.commit()
            time.sleep(max(0.3, robot.crawl_delay(UA) or 0))
            response = fetch(
                url, max_bytes=32_000_000 if kind == "map" else 4_000_000, user_agent=UA
            )
            error = None
            status = response["status"]
            data = response.get("data")
            if data and hostname(response["final_url"]) != domain:
                status = "cross_publisher_redirect"
                data = None
            if data:
                try:
                    if kind == "feed":
                        parsed = feedparser.parse(data)
                        for entry in parsed.entries:
                            link = normalize_url(entry.get("link", ""))
                            if not link or hostname(link) != domain:
                                continue
                            date = entry.get("published")
                            if entry.get("published_parsed"):
                                date = datetime(
                                    *entry.published_parsed[:6], tzinfo=timezone.utc
                                ).isoformat()
                            if year2026(date):
                                store(
                                    dict(
                                        link=link,
                                        title=entry.get("title", ""),
                                        description=BeautifulSoup(
                                            entry.get("summary", ""), "html.parser"
                                        ).get_text(" ", strip=True),
                                        content="",
                                        pub_date=date,
                                        date_basis="rss_published",
                                    )
                                )
                            elif not date:
                                add(link, "article")
                    elif kind == "map":
                        for map_kind, record in sitemap(data):
                            link = record["loc"]
                            if map_kind == "sitemapindex":
                                add(link, "map")
                            else:
                                publication = record.get("publication_date")
                                known_date = False
                                if publication:
                                    try:
                                        datetime.fromisoformat(publication.replace("Z", "+00:00"))
                                        known_date = True
                                    except ValueError:
                                        pass
                                if known_date and not year2026(publication):
                                    db.execute(
                                        "UPDATE frontier SET status='outside_year_metadata' WHERE url=? AND status='pending'",
                                        (normalize_url(link),),
                                    )
                                elif year2026(publication) and record.get("title"):
                                    store(
                                        dict(
                                            link=link,
                                            title=record["title"],
                                            description="",
                                            content="",
                                            pub_date=publication,
                                            date_basis="news_sitemap_publication",
                                        )
                                    )
                                elif plausible_article(link):
                                    # URL year is only a discovery optimization, never publication proof.
                                    years = re.findall(r"/(20\d{2})/", link)
                                    if not years or "2026" in years:
                                        add(link, "article")
                    else:
                        soup = BeautifulSoup(data, "html.parser")
                        if kind == "home":
                            for node in soup.select("link[href]"):
                                if "rss" in node.get("type", "") or "atom" in node.get("type", ""):
                                    add(urljoin(url, node["href"]), "feed")
                            for node in soup.select("a[href],link[href]"):
                                if "sitemap" in node["href"].lower():
                                    add(urljoin(url, node["href"]), "map")
                        else:
                            date = publication_time(soup)
                            if year2026(date):
                                title = soup.select_one("h1") or soup.title
                                description = soup.select_one('meta[name="description"]')
                                body, method = extract_body(data)
                                store(
                                    dict(
                                        link=url,
                                        title=title.get_text(" ", strip=True) if title else "",
                                        description=description.get("content", "")
                                        if description
                                        else "",
                                        content=body or "",
                                        pub_date=date,
                                        date_basis="page_publication_metadata",
                                        body_method=method,
                                    )
                                )
                            else:
                                status = "outside_year_or_undated"
                except Exception as exc:
                    status = "parse_error"
                    error = repr(exc)
            else:
                error = response.get("error") or str(response.get("http_status", ""))
            transient = response.get("status") == "network_error" or response.get(
                "http_status"
            ) in (408, 429, 500, 502, 503, 504)
            attempts = (
                db.execute("SELECT attempts FROM frontier WHERE url=?", (url,)).fetchone()[0] + 1
            )
            if transient and attempts < 3:
                status = "pending"
                time.sleep(min(10, 2**attempts))
            db.execute(
                "UPDATE frontier SET status=?,error=?,attempts=? WHERE url=?",
                (status, error, attempts, url),
            )
            db.commit()
            count += 1
            if count % 25 == 0:
                progress()
                export(db, output)
        export(db, output)
        pending = db.execute("SELECT count(*) FROM frontier WHERE status='pending'").fetchone()[0]
        return progress(
            "paused" if (HOME / "STOP").exists() else "yielded" if pending else "frontier_exhausted"
        )
    finally:
        db.close()


def export(db, output):
    # Shards are append-only; the SQLite primary key is the durable ingestion boundary.
    marker = metadata_path(output / "export_checkpoint.json")
    marker.parent.mkdir(parents=True, exist_ok=True)
    if not marker.exists() and (output / "export_checkpoint.json").is_file():
        (output / "export_checkpoint.json").rename(marker)
    last = json.loads(marker.read_text())["rowid"] if marker.exists() else 0
    valid = (
        " AND valid_article=1"
        if "valid_article" in {row[1] for row in db.execute("PRAGMA table_info(articles)")}
        else ""
    )
    rows = db.execute(
        "SELECT rowid,payload FROM articles WHERE rowid>?" + valid + " ORDER BY rowid", (last,)
    ).fetchall()
    if rows:
        target = output / f"articles_{rows[0][0]:010d}_{rows[-1][0]:010d}.orc"
        temporary = target.with_suffix(".tmp")
        write_frame(
            pl.DataFrame([json.loads(payload) for _, payload in rows], infer_schema_length=None),
            temporary,
        )
        temporary.replace(target)
        publish(target)
        atomic_json(marker, {"rowid": rows[-1][0]})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=20)
    parser.add_argument("--domain", action="append")
    args = parser.parse_args()
    HOME.mkdir(parents=True, exist_ok=True)
    (HOME / "finished.json").unlink(missing_ok=True)
    registry = [r for r in sources() if not args.domain or r["domain"] in args.domain]
    atomic_json(
        HOME / "run.json", dict(started_at=now(), sources=registry, year=2026, bronze=str(BRONZE))
    )
    atomic_json(
        BRONZE / "dataset_contract.json",
        dict(
            parser_version=PARSER_VERSION,
            year=2026,
            immutable_raw_shards=True,
            article_url_validation="preprocessors.history_urls.invalid_history_url",
            note="Earlier parser shards are retained for audit; resource/enclosure URLs must be excluded from Silver and Gold.",
            validity_indices=str(HOME / "<publisher>/frontier.sqlite"),
            progress=str(HOME / "summary.json"),
        ),
    )
    results = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        jobs = {pool.submit(crawl, row): row["domain"] for row in registry}
        lookup = {row["domain"]: row for row in registry}
        while jobs:
            done, _ = wait(jobs, return_when=FIRST_COMPLETED)
            for job in done:
                domain = jobs.pop(job)
                try:
                    result = job.result()
                except Exception as error:
                    result = dict(
                        domain=domain, status="failed", error=repr(error), updated_at=now()
                    )
                    atomic_json(HOME / domain / "progress.json", result)
                results[domain] = result
                print(json.dumps(result), flush=True)
                atomic_json(HOME / "completed_sources.json", list(results.values()))
                if result["status"] == "yielded" and not (HOME / "STOP").exists():
                    jobs[pool.submit(crawl, lookup[domain])] = domain
    atomic_json(
        HOME / "finished.json",
        dict(
            finished_at=now(),
            status="paused" if (HOME / "STOP").exists() else "frontier_drained",
            source_results=list(results.values()),
            coverage_claim="Accessible discovered frontier; source errors and archive gaps remain explicit.",
        ),
    )


if __name__ == "__main__":
    main()
