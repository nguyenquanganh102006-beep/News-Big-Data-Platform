"""Crawl only. Append verified articles to Bronze. Create history_500k/STOP to pause."""

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone
import argparse
import json
import os
import re
import shutil
import sqlite3
import threading
import tempfile
import time
from urllib.robotparser import RobotFileParser
from uuid import uuid4

import feedparser
from lxml import html, etree
import polars as pl
from scripts.maintenance.history_inventory import HOME, BRONZE, key, inventory
from scripts.maintenance.crawl_history_2026 import (
    sources,
    UA,
    fetch,
    hostname,
    sitemap,
    normalize_url,
    invalid_history_url,
    plausible_article,
    atomic_json,
    now,
)
from news_platform.common.local_files import table_paths
from news_platform.common.bronze_layout import publish,entries
from news_platform.common.local_orc import read_frame, read_table, write_frame
from news_platform.matching.locking import writer_lock

# Keep the old directory and shard prefix so previous captures count on restart.
TARGET = 1_000_000
WORKERS = 28
STOP = HOME / "STOP"
OLD = HOME.parent / "history_2026"
LIMIT = 8 * 2**30
MAP_SLOTS = threading.Semaphore(3)


def year_of(value):
    try:
        date = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if date.tzinfo and date > datetime.now(timezone.utc):
            return None
        if not date.tzinfo and date > datetime.now():
            return None
        return date.year
    except (ValueError, TypeError, AttributeError):
        return None


def page(data, url, year):
    parser = html.HTMLParser(encoding="utf-8") if b"utf-8" in data[:8192].lower() else None
    doc = html.fromstring(data, parser=parser)
    meta = {
        (m.get("property") or m.get("name") or m.get("itemprop") or "").lower(): m.get(
            "content", ""
        ).strip()
        for m in doc.iter("meta")
    }
    date = next(
        (
            meta[k]
            for k in (
                "article:published_time",
                "datepublished",
                "pubdate",
                "publishdate",
                "originalpublicationdate",
                "parsely-pub-date",
                "date",
            )
            if year_of(meta.get(k))
        ),
        None,
    )
    body = ""
    title = meta.get("og:title") or " ".join(doc.xpath("//h1[1]//text()")).strip()
    for text in doc.xpath('//script[@type="application/ld+json"]/text()'):
        try:
            nodes = [json.loads(text)]
        except ValueError:
            continue
        while nodes:
            node = nodes.pop()
            if isinstance(node, list):
                nodes.extend(node)
            if not isinstance(node, dict):
                continue
            nodes.extend([node.get("@graph"), node.get("mainEntity")])
            if year_of(node.get("datePublished")):
                date = date or node["datePublished"]
                title = title or node.get("headline")
            if isinstance(node.get("articleBody"), str):
                body = node["articleBody"]
    if not date:
        date = next((t for t in doc.xpath("//time[@datetime]/@datetime") if year_of(t)), None)
    if year_of(date) != year or not title:
        return None
    if not body:
        paragraphs = doc.xpath(
            '//article//p | //*[@itemprop="articleBody" or @class="entry-content" or @class="article-body"]//p'
        )
        body = "\n".join(p.text_content().strip() for p in paragraphs)
    return dict(
        link=url,
        title=title,
        description=meta.get("description") or meta.get("og:description", ""),
        content=body,
        pub_date=date,
        date_basis="page_publication_metadata",
    )


def feed_rows(data):
    for item in feedparser.parse(data).entries:
        stamp = item.get("published_parsed")
        if not stamp:
            continue
        desc = item.get("summary", "")
        yield dict(
            link=item.get("link", ""),
            title=item.get("title", ""),
            description=html.fromstring(desc).text_content() if desc.strip() else "",
            pub_date=datetime(*stamp[:6], tzinfo=timezone.utc).isoformat(),
            date_basis="rss_published",
        )


def legacy(domain, year, dated):
    path = OLD / domain / "frontier.sqlite"
    if not path.exists():
        return
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, check_same_thread=False)
    try:
        db.execute("PRAGMA cache_size=-128")
        comparison = ">0" if dated else "=0"
        status = (
            "status='pending'"
            if year == 2026
            else "status IN ('pending','outside_year_or_undated','outside_year_metadata')"
        )
        for (url,) in db.execute(
            f"SELECT url FROM frontier WHERE {status} AND kind='article' AND instr(url,?){comparison}",
            (str(year),),
        ):
            yield url
    finally:
        db.close()


def supplement_index():
    """Load only URLs, never article bodies or the live MongoDB collections."""
    folder = OLD.parent / "phase7/historical_backfill"
    expected = json.loads((folder / "inventory.json").read_bytes())["unique_articles"]
    index = set()
    rows = 0
    # Frozen backfill inputs can predate the ORC migration.
    for f in table_paths(folder / "input", "*"):
        links = read_table(f, columns=["link"])["link"]
        rows += len(links)
        index.update(key(link) for link in links.to_pylist())
    if rows != expected:
        raise ValueError(f"Incomplete history input: {rows} / {expected}")
    print("History URL index", rows, len(index), flush=True)
    return index


def archive_sitemap(data):
    # Recover unescaped ampersands only. Do not invent tags or publication dates.
    import gzip
    import io

    if data[:2] == b"\x1f\x8b":
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as f:
            data = f.read(32_000_001)
    if len(data) > 32_000_000:
        raise ValueError("Sitemap too large")
    yield from sitemap(
        re.sub(rb"&(?!amp;|lt;|gt;|quot;|apos;|#\d+;|#x[\da-fA-F]+;)", b"&amp;", data)
    )


def wordpress_posts(request, base, year):
    for number in range(1, 1000000):
        url = (
            f"{base}/wp-json/wp/v2/posts?per_page=100&page={number}"
            f"&after={year - 1}-12-31T00:00:00&before={year + 1}-01-02T00:00:00"
            "&_fields=link,date_gmt,title,excerpt"
        )
        status, data = request(url)
        if not data:
            yield "wp_" + status, []
            return
        try:
            posts = json.loads(data)
            if not isinstance(posts, list):
                raise ValueError
            rows = []
            for post in posts:
                date = (post.get("date_gmt") or "") + "Z"
                title = post.get("title", {}).get("rendered", "")
                if title.strip() and year_of(date) == year:
                    desc = post.get("excerpt", {}).get("rendered", "")
                    rows.append(
                        dict(
                            link=post.get("link", ""),
                            title=html.fromstring(title).text_content(),
                            description=html.fromstring(desc).text_content()
                            if desc.strip()
                            else "",
                            pub_date=date,
                            date_basis="wordpress_date_gmt",
                        )
                    )
        except (ValueError, AttributeError, etree.ParserError):
            yield "wp_parse_error", []
            return
        yield "wp_ok", rows
        if len(posts) < 100:
            return


def urls(source, year, supplement=False):
    domain = source["domain"]
    base = "https://" + domain
    robot = RobotFileParser()
    result = fetch(base + "/robots.txt", user_agent=UA)
    if result.get("http_status") != 404 and result["status"] != "ok":
        yield "robots_unavailable", []
        return
    lines = result.get("data", b"").decode("utf8", "replace").splitlines()
    robot.parse(lines)
    delay = max(0.4, robot.crawl_delay(UA) or 0)
    rate = robot.request_rate(UA)
    if rate and rate.requests:
        delay = max(delay, rate.seconds / rate.requests)
    last = time.monotonic()

    def request(url, is_map=False):
        nonlocal last
        if not robot.can_fetch(UA, url):
            return "robots_denied", None
        time.sleep(max(0, last + delay - time.monotonic()))
        response = fetch(url, max_bytes=16_000_000 if is_map else 4_000_000, user_agent=UA)
        last = time.monotonic()
        if response.get("http_status") in (429, 503):
            last += 30
        if response["status"] != "ok":
            return str(response.get("http_status") or response["status"]), None
        if hostname(response["final_url"]) != domain:
            return "offsite", None
        return "ok", response["data"]

    def local(link):
        url = normalize_url(link)
        if url and hostname(url) == domain:
            return url

    yield "robots_ok", []
    if supplement:
        wp = wordpress_posts(request, base, year)
        yield next(wp)
    for feed in source["feeds"]:
        url = local(feed)
        if not url:
            continue
        status, data = request(url)
        try:
            yield "rss_" + status, list(feed_rows(data)) if data else []
        except Exception:
            yield "rss_parse_error", []
    maps = deque(
        [line.split(":", 1)[1].strip() for line in lines if line.lower().startswith("sitemap:")]
    )
    maps.extend(
        base + p
        for p in [
            "/news-sitemap.xml",
            "/sitemap-news.xml",
            "/sitemap.xml",
            "/sitemap_index.xml",
            "/sitemap-index.xml",
            "/wp-sitemap.xml",
        ]
    )
    if supplement:
        for stage in ("direct", "extra"):
            record = OLD.parent / "phase01_analysis" / stage / (domain + ".json")
            if record.exists():
                for entry in json.loads(record.read_bytes()).get("log", []):
                    if (
                        len(entry) >= 3
                        and entry[2] in ("sitemapindex", "urlset")
                        and local(entry[0])
                    ):
                        maps.append(entry[0])
    maps_seen = set()

    def discover():
        while maps:
            url = local(maps.popleft())
            if not url or url in maps_seen:
                continue
            maps_seen.add(url)
            years = re.findall(r"(?<!\d)(20[012]\d)(?:[01]\d)?(?!\d)", url)
            if years and str(year) not in years:
                continue
            links, news, children = [], [], []
            try:
                with MAP_SLOTS:
                    status, data = request(url, True)
                    if data:
                        for kind, entry in (archive_sitemap if supplement else sitemap)(data):
                            link = entry["loc"]
                            if kind == "sitemapindex":
                                children.append(link)
                                continue
                            date = entry.get("publication_date")
                            if year_of(date) == year and entry.get("title"):
                                news.append(
                                    dict(
                                        link=link,
                                        title=entry["title"],
                                        pub_date=date,
                                        date_basis="news_sitemap_publication",
                                    )
                                )
                            elif not year_of(date) and plausible_article(link):
                                hints = re.findall(r"/(20\d\d)/", link)
                                if not hints or str(year) in hints:
                                    links.append(link)
                    data = None
                children.sort(key=lambda u: ("news" in u.lower(), str(year) in u, u), reverse=True)
                maps.extend(children)
            except Exception:
                status = "parse_error"
            links.sort(key=lambda u: str(year) in u, reverse=True)
            with tempfile.SpooledTemporaryFile(
                max_size=128 * 1024, mode="w+t", encoding="utf8"
            ) as spool:
                for link in links:
                    if not any(char.isspace() for char in link):
                        spool.write(link + "\n")
                links.clear()
                spool.seek(0)
                yield "map_" + status, news
                news.clear()
                for link in spool:
                    yield link.strip(), None

    pending = deque([discover(), legacy(domain, year, True)])
    if supplement:
        pending.appendleft(wp)
    fallback = legacy(domain, year, False)
    skipped = 0
    while pending or fallback is not None:
        if not pending:
            pending.append(fallback)
            fallback = None
        stream = pending.popleft()
        item = next(stream, None)
        if item is None:
            continue
        pending.append(stream)
        if isinstance(item, tuple):
            if item[1] is not None:
                yield item
                continue
            item = item[0]
        url = local(item)
        fingerprint = key(url)
        if (
            not url
            or fingerprint in known
            or fingerprint in attempted
            or invalid_history_url(url, domain)
        ):
            skipped += 1
            if skipped % 1000 == 0:
                yield "skip_1000", []
            continue
        attempted.add(fingerprint)
        status, data = request(url)
        row = None
        if data:
            try:
                row = page(data, url, year)
                status = "saved_candidate" if row else "outside_year_or_missing"
            except Exception:
                status = "parse_error"
        yield "article_" + status, [row] if row else []


def run(supplement=False):
    global known, attempted
    years = (2026,) if supplement else (2026, 2025)
    prefix = "supplement_" if supplement else "backfill500k_"
    if supplement:
        known = supplement_index()
    else:
        index = HOME / "existing_articles.bin"
        if not index.exists():
            inventory()
        raw = index.read_bytes()
        if len(raw) % 16:
            raise ValueError(
                "Truncated URL index. Rebuild it using python -m scripts.maintenance.history_inventory"
            )
        known = {raw[i : i + 16] for i in range(0, len(raw), 16)}
        del raw
    by_domain, by_year, by_lang = Counter(), Counter(), Counter()
    registry = sources()
    root=BRONZE.parent if BRONZE.name=="supplement" else BRONZE
    for y in years:
        folder=(BRONZE / f"history_{y}").absolute()
        files={p:p for p in table_paths(folder, f"*/{prefix}*")}
        for original,physical,_ in entries(root):
            if original.parent.parent==folder and original.name.startswith(prefix):
                files[original]=physical
        for logical,f in files.items():
            frame = read_frame(f, columns=["link", "language"])
            for link, lang in frame.select("link", "language").iter_rows():
                known.add(key(link))
                by_domain[logical.parent.name] += 1
                by_year[y] += 1
                by_lang[lang] += 1
    totals = Counter()
    started = now()
    last = time.monotonic()
    count = sum(by_year.values())
    saved = count
    buffers = {}
    statuses = {}

    def flush():
        nonlocal saved
        for domain, rows in buffers.items():
            if not rows:
                continue
            folder = BRONZE / f"history_{year}" / domain
            folder.mkdir(parents=True, exist_ok=True)
            target = folder / (prefix + uuid4().hex + ".orc")
            tmp = target.with_suffix(".tmp")
            write_frame(pl.DataFrame(rows, infer_schema_length=None), tmp)
            tmp.rename(target)
            publish(target)
            saved += len(rows)
            rows.clear()

    def report(status):
        atomic_json(
            HOME / "progress.json",
            dict(
                status=status,
                pid=os.getpid(),
                started=started,
                updated=now(),
                target=TARGET,
                year=year,
                accepted=count,
                saved=saved,
                by_year=by_year,
                by_language=by_lang,
                configured=len(registry),
                sources_with_new_rows=len(by_domain),
                requests=totals,
                by_domain=by_domain,
                sources=statuses,
            ),
        )
        print(now(), status, year, count, saved, len(by_domain), flush=True)

    for year in years:
        attempted = set()
        queue = deque((s, urls(s, year, supplement)) for s in registry)
        jobs = {}
        statuses.clear()
        checkpoint = time.monotonic()
        report("running")
        with ThreadPoolExecutor(max_workers=WORKERS) as pool:
            while jobs or queue:
                if (
                    (TARGET is not None and count >= TARGET)
                    or STOP.exists()
                    or shutil.disk_usage(HOME).free < LIMIT
                ):
                    break
                while queue and len(jobs) < WORKERS:
                    s, it = queue.popleft()
                    jobs[pool.submit(next, it, None)] = (s, it)
                done, _ = wait(jobs, timeout=2, return_when=FIRST_COMPLETED)
                for job in done:
                    s, it = jobs.pop(job)
                    domain = s["domain"]
                    try:
                        result = job.result()
                    except Exception as error:
                        statuses[domain] = "error: " + repr(error)[:160]
                        continue
                    if result is None:
                        if statuses.get(domain) != "robots_unavailable":
                            statuses[domain] = "exhausted"
                        continue
                    status, rows = result
                    totals[status] += 1
                    statuses[domain] = status
                    queue.append((s, it))
                    for item in rows:
                        if TARGET is not None and count >= TARGET:
                            break
                        link = normalize_url(item.get("link", ""))
                        k = key(link)
                        title = item.get("title")
                        if (
                            not k
                            or k in known
                            or not isinstance(title, str)
                            or not title.strip()
                            or year_of(item.get("pub_date")) != year
                            or invalid_history_url(link, domain)
                        ):
                            continue
                        row = dict(
                            link=link,
                            title=title.strip(),
                            description=item.get("description") or "",
                            content=item.get("content") or "",
                            pub_date=item["pub_date"],
                            date_basis=item["date_basis"],
                            source=s["source"],
                            source_domain=domain,
                            language=s["language"],
                            collected_at=now(),
                            parser_version="supplement-2026-v1"
                            if supplement
                            else "history-500k-v1",
                        )
                        buffers.setdefault(domain, []).append(row)
                        count += 1
                        known.add(k)
                        by_domain[domain] += 1
                        by_year[year] += 1
                        by_lang[s["language"]] += 1
                tick = time.monotonic()
                if (
                    tick - checkpoint > (45 if supplement else 180)
                    or count - saved >= 5000
                    or (not saved and count >= 100)
                ):
                    flush()
                    checkpoint = tick
                if tick - last >= 15:
                    report("running")
                    last = tick
        flush()
        if (
            (TARGET is not None and count >= TARGET)
            or STOP.exists()
            or shutil.disk_usage(HOME).free < LIMIT
        ):
            report(
                "target_reached"
                if (TARGET is not None and count >= TARGET)
                else "paused"
                if STOP.exists()
                else "low_disk"
            )
            return
    report("accessible_sources_exhausted")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--supplement-2026", action="store_true")
    parser.add_argument("--workers", type=int, default=WORKERS)
    args = parser.parse_args()
    WORKERS = args.workers
    if args.supplement_2026:
        HOME = HOME.parent / "supplement_2026"
        BRONZE = BRONZE / "supplement"
        TARGET = None
        STOP = HOME / "STOP"
    with writer_lock(HOME / "collector"):
        run(args.supplement_2026)
