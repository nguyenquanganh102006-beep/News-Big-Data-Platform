"""Checkpointed body backfill, strictly limited to published accident-labelled URLs."""

import argparse
from contextlib import closing
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone
import hashlib
import heapq
import json
from pathlib import Path
import sqlite3
import sys
import threading
import time
from urllib.parse import urljoin, urlsplit, urlunsplit
from urllib.robotparser import RobotFileParser

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
import requests
from urllib3.exceptions import HTTPError
from news_platform.common.local_orc import write_frame
from news_platform.common.bronze_layout import publish
from news_platform.streaming.relay import mongo
from news_platform.common.config import atomic_json
from news_platform.ingestion.article_body import parse_body, VERSION, title_score
from news_platform.matching.locking import writer_lock
from news_platform.preprocessing.history_urls import invalid_history_url
from scripts.maintenance.crawl_english_sources import safe_url, hostname

HOME = ROOT / "data_artifacts/accident_bodies"
BRONZE = ROOT / "data/bronze/history_2026"
UA = "NewsPlatformBodyBackfill/1.0"
LOCAL = threading.local()
ROBOTS = {}
ROBOTS_LOCK = threading.Lock()
REQUEST_LOCKS = defaultdict(threading.Lock)
LAST_REQUEST = {}
INTERVALS = {}


def now():
    return datetime.now(timezone.utc).isoformat()


def session():
    if not hasattr(LOCAL, "session"):
        LOCAL.session = requests.Session()
    return LOCAL.session


def download(url, origin):
    started = time.monotonic()
    for _ in range(5):
        if not safe_url(url) or hostname(url) != hostname(origin):
            return dict(status="cross_site_redirect", final_url=url)
        try:
            host = hostname(url)
            with REQUEST_LOCKS[host]:
                interval = INTERVALS.get(host, 0.4)
                time.sleep(max(0, interval - (time.monotonic() - LAST_REQUEST.get(host, 0))))
                LAST_REQUEST[host] = time.monotonic()
            started = time.monotonic()
            with session().get(
                url, timeout=(5, 15), stream=True, allow_redirects=False, headers={"User-Agent": UA}
            ) as response:
                if response.status_code in (301, 302, 303, 307, 308):
                    url = urljoin(url, response.headers.get("Location", ""))
                    continue
                result = dict(
                    status="ok" if response.status_code == 200 else "http_error",
                    http_status=response.status_code,
                    final_url=url,
                    content_type=response.headers.get("Content-Type", ""),
                    retry_after=response.headers.get("Retry-After"),
                )
                if response.status_code != 200:
                    return result
                content = bytearray()
                while True:
                    if time.monotonic() - started > 45:
                        return dict(result, status="download_timeout")
                    part = response.raw.read1(65536, decode_content=True)
                    if not part:
                        break
                    content.extend(part)
                    if len(content) > 4_000_000:
                        return dict(result, status="too_large")
                return dict(result, data=bytes(content))
        except (requests.RequestException, HTTPError) as error:
            return dict(status="network_error", error=str(error)[:300], final_url=url)
    return dict(status="redirect_limit", final_url=url)


def permission(url):
    host = urlsplit(url).netloc
    with ROBOTS_LOCK:
        cached = ROBOTS.get(host)
    if cached:
        return cached
    base = f"{urlsplit(url).scheme}://{host}"
    response = download(base + "/robots.txt", base)
    for delay in (2, 4):
        if response.get("status") != "network_error" and response.get("http_status") not in (
            408,
            429,
            500,
            502,
            503,
            504,
        ):
            break
        if response.get("http_status") == 429:
            break
        time.sleep(delay)
        response = download(base + "/robots.txt", base)
    robot = RobotFileParser()
    if response.get("http_status") == 404:
        robot.parse([])
        status = "ok"
    elif response["status"] == "ok" and b"<html" not in response["data"][:1000].lower():
        robot.parse(response["data"].decode("utf-8", errors="replace").splitlines())
        status = "ok"
    else:
        status = "robots_unavailable"
    value = (robot, status)
    rate = robot.request_rate(UA)
    INTERVALS[hostname(url)] = max(
        0.4, robot.crawl_delay(UA) or 0, rate.seconds / rate.requests if rate else 0
    )
    with ROBOTS_LOCK:
        ROBOTS[host] = value
    return value


def resolve_article_url(row):
    """TOI image aliases share a content id; require the real URL in its saved sitemap."""
    url = row["link"]
    parts = urlsplit(url)
    if hostname(url) != "timesofindia.indiatimes.com" or "/photo/" not in parts.path:
        return url
    candidate = urlunsplit(
        (parts.scheme, parts.netloc, parts.path.replace("/photo/", "/articleshow/"), "", "")
    )
    index = ROOT / "data_artifacts/history_2026" / hostname(url) / "frontier.sqlite"
    if not index.exists():
        return url
    with closing(sqlite3.connect(index, timeout=10)) as db:
        match = db.execute(
            "SELECT payload FROM articles WHERE url=? AND valid_article=1", (candidate,)
        ).fetchone()
    if match and title_score(row["title"], json.loads(match[0]).get("title", "")) >= 0.85:
        return candidate
    return url


def collect(row):
    url = resolve_article_url(row)
    alias = dict(recovered_article_url=url) if url != row["link"] else {}
    robot, status = permission(url)
    if status != "ok":
        return dict(status=status, content="", checked_at=now(), **alias)
    if not robot.can_fetch(UA, url):
        return dict(status="robots_denied", content="", checked_at=now(), **alias)
    response = download(url, url)
    for delay in (2, 4):
        if response.get("status") != "network_error" and response.get("http_status") not in (
            408,
            500,
            502,
            503,
            504,
        ):
            break
        time.sleep(delay)
        response = download(url, url)
    html = response.pop("data", None)
    response["checked_at"] = now()
    response.update(alias)
    if not html:
        return dict(response, content="")
    if "html" not in response.get("content_type", "").lower():
        return dict(response, status="not_html", content="")
    parsed = parse_body(
        html, source=row["source"], url=response["final_url"], expected_title=row["title"]
    )
    return dict(response, **parsed, page_sha256=hashlib.sha256(html).hexdigest())


SCOPE = {"accident_label": "accident", "is_duplicate": False}
BODY_FIELDS = {
    key: 1
    for key in (
        "article_key",
        "accident_label",
        "is_duplicate",
        "source",
        "language",
        "link",
        "title",
        "description",
        "content",
        "pub_date",
        "published_at",
    )
}


def initialize(db):
    """Select only current MongoDB accidents. SQLite holds the crawler's resumable work list."""
    db.executescript("""CREATE TABLE IF NOT EXISTS queue(article_key TEXT PRIMARY KEY,host TEXT,priority INTEGER,payload TEXT,
        status TEXT DEFAULT 'pending',attempts INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS results(id INTEGER PRIMARY KEY AUTOINCREMENT,article_key TEXT UNIQUE,payload TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS pending_priority ON queue(status,priority);""")
    client, gold = mongo()
    try:
        with client.start_session(snapshot=True) as snap, db:
            head = gold.head.find_one({"_id": "gold"}, session=snap)
            if not head:
                raise RuntimeError("MongoDB Gold is not initialized")
            pending = {
                r["_id"] for r in gold.reviews.find({"status": "pending"}, {"_id": 1}, session=snap)
            }
            # Inactive entries remain recoverable. A prior snapshot cannot authorize a new request.
            db.execute(
                "UPDATE queue SET status='out_of_scope' WHERE status IN ('pending','working')"
            )
            selected = 0
            for row in gold.catalog.find(SCOPE, BODY_FIELDS, session=snap):
                if invalid_history_url(row.get("link")):
                    continue
                key = row["article_key"]
                if key != row["_id"]:
                    raise ValueError("Unexpected Gold catalog key")
                row["pub_date"] = row.get("pub_date") or row.get("published_at")
                priority = 0 if key in pending else 1
                existing = len((row.get("content") or "").strip()) >= 300 and priority != 0
                db.execute(
                    """INSERT INTO queue(article_key,host,priority,payload,status) VALUES (?,?,?,?,?)
                       ON CONFLICT(article_key) DO UPDATE SET host=excluded.host,priority=excluded.priority,
                       payload=excluded.payload,status=excluded.status
                       WHERE queue.status IN ('out_of_scope','existing')""",
                    (
                        key,
                        hostname(row["link"]),
                        priority,
                        json.dumps(row, ensure_ascii=False, default=str),
                        "existing" if existing else "pending",
                    ),
                )
                selected += 1
    finally:
        client.close()
    value = dict(
        database=gold.name,
        revision=head["revision"],
        selected=selected,
        matching_pending=len(pending),
        scope="accident and not content-duplicate only; uncertain/not_accident never requested",
        started_at=now(),
        parser_version=VERSION,
    )
    atomic_json(HOME / "input_manifest.json", value)
    return value


def exported_article(row, result):
    value = {
        name: row.get(name) or ""
        for name in ("source", "title", "description", "content", "link", "language")
    }
    value.update(
        content=result.get("content") or row.get("content") or "",
        title=result.get("page_title") or row["title"],
        description=result.get("page_description") or row.get("description") or "",
        pub_date=row.get("pub_date"),
        article_key=row["article_key"],
        source_domain=hostname(row["link"]),
        crawled_at=result["checked_at"],
        body_fetch_status=result["status"],
        body_fetch_url=result.get("final_url"),
        body_method=result.get("method"),
        body_parser_version=result.get("parser_version", VERSION),
        rss_title=row["title"],
    )
    if result.get("recovered_article_url"):
        from news_platform.preprocessing.utils import (
            dedup_normalize_article_url,
            dedup_make_article_key,
        )

        value.update(
            link=result["recovered_article_url"],
            body_original_link=row["link"],
            body_original_article_key=row["article_key"],
        )
        value["article_key"] = dedup_make_article_key(
            row["source"], dedup_normalize_article_url(value["link"])
        )
    if not value["pub_date"] and result.get("published_at"):
        try:
            date = datetime.fromisoformat(result["published_at"].replace("Z", "+00:00"))
            if date.tzinfo is not None:
                value["pub_date"] = date.isoformat()
        except (ValueError, TypeError):
            pass
    return value


def promote_summaries(db):
    """Reuse verified public descriptions; never pretend a video description is its body."""
    import re

    changed = 0
    for key, payload in db.execute(
        "SELECT q.article_key,r.payload FROM queue q JOIN results r USING(article_key) WHERE q.status IN ('body_missing','video_without_body')"
    ).fetchall():
        value = json.loads(payload)
        article = value["article"]
        result = value["result"]
        description = result.get("page_description") or ""
        stop = {
            "the",
            "a",
            "an",
            "in",
            "on",
            "to",
            "for",
            "of",
            "with",
            "and",
            "from",
            "as",
            "is",
            "at",
            "by",
            "after",
            "that",
            "it",
            "was",
            "were",
            "this",
        }
        tokens = lambda text: set(re.findall(r"\w+", text.casefold())) - stop
        generic = any(
            text in description.casefold()
            for text in (
                "get the latest",
                "stay up to date",
                "latest news from",
                "breaking news and",
                "báo điện tử",
                "tin tức mới nhất",
            )
        )
        if (
            len(description) < 80
            or generic
            or len(tokens(article["title"]) & tokens(description)) < 3
        ):
            continue
        video = result.get("video_page") or "/video/" in urlsplit(article["link"]).path
        result.update(
            status="video_summary_only" if video else "summary_only",
            method="verified_page_description",
            content="",
            metadata_only=True,
        )
        db.execute(
            "INSERT OR REPLACE INTO results(article_key,payload) VALUES (?,?)",
            (key, json.dumps(value, ensure_ascii=False, default=str)),
        )
        db.execute("UPDATE queue SET status=? WHERE article_key=?", (result["status"], key))
        changed += 1
    db.commit()
    return changed


def export(db):
    checkpoint = HOME / "export.json"
    last = json.loads(checkpoint.read_text())["id"] if checkpoint.exists() else 0
    records = db.execute(
        "SELECT id,payload FROM results WHERE id>? ORDER BY id", (last,)
    ).fetchall()
    if not records:
        return
    groups = defaultdict(list)
    for identifier, payload in records:
        value = json.loads(payload)
        if value["result"]["status"] in ("ok", "summary_only", "video_summary_only"):
            row = exported_article(value["article"], value["result"])
            groups[row["source_domain"]].append(row)
    for domain, rows in groups.items():
        folder = BRONZE / domain
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"body_accidents_{records[0][0]:08d}_{records[-1][0]:08d}.orc"
        temporary = path.with_suffix(".tmp")
        write_frame(pl.DataFrame(rows, infer_schema_length=None), temporary)
        temporary.replace(path)
        publish(path)
    atomic_json(checkpoint, dict(id=records[-1][0], updated_at=now()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Reclassify/extract/match only the fetched accident updates and publish after collection",
    )
    parser.add_argument(
        "--retry-status",
        action="append",
        default=[],
        help="Retry a recorded failure status, at most three attempts",
    )
    parser.add_argument(
        "--per-host",
        type=int,
        default=2,
        help="Concurrent slots per publisher; robot delays still apply to request starts",
    )
    args = parser.parse_args()
    HOME.mkdir(parents=True, exist_ok=True)
    with writer_lock(HOME / "collector"):
        db = sqlite3.connect(HOME / "queue.sqlite")
        db.execute("PRAGMA journal_mode=WAL")
        queues = defaultdict(deque)
        for status in args.retry_status:
            if status in ("ok", "existing", "working", "pending", "out_of_scope"):
                raise ValueError("Only failed statuses can be retried")
            db.execute("UPDATE queue SET status='pending' WHERE status=? AND attempts<3", (status,))
        db.commit()
        manifest = initialize(db)
        for key, host, priority in db.execute(
            "SELECT article_key,host,priority FROM queue WHERE status='pending' ORDER BY priority,article_key"
        ):
            queues[host].append((priority, key))
        heap = [
            (items[index][0], host)
            for host, items in queues.items()
            for index in range(min(args.per_host, len(items)))
        ]
        heapq.heapify(heap)

        def report(phase):
            counts = dict(db.execute("SELECT status,count(*) FROM queue GROUP BY status"))
            atomic_json(
                HOME / "progress.json",
                dict(
                    phase=phase,
                    pid=__import__("os").getpid(),
                    scope=manifest["scope"],
                    targets=manifest["selected"],
                    counts=counts,
                    updated_at=now(),
                ),
            )

        report("running")
        last = time.monotonic()
        completed = 0
        try:
            with ThreadPoolExecutor(max_workers=args.workers) as pool:
                jobs = {}
                while heap or jobs:
                    while heap and len(jobs) < args.workers and not (HOME / "STOP").exists():
                        _, host = heapq.heappop(heap)
                        if not queues[host]:
                            continue
                        _, key = queues[host].popleft()
                        row = json.loads(
                            db.execute(
                                "SELECT payload FROM queue WHERE article_key=?", (key,)
                            ).fetchone()[0]
                        )
                        db.execute(
                            "UPDATE queue SET status='working',attempts=attempts+1 WHERE article_key=?",
                            (key,),
                        )
                        db.commit()
                        jobs[pool.submit(collect, row)] = (host, key, row)
                    if not jobs:
                        break
                    done, _ = wait(jobs, timeout=1, return_when=FIRST_COMPLETED)
                    for job in done:
                        host, key, row = jobs.pop(job)
                        try:
                            result = job.result()
                        except Exception as error:
                            result = dict(
                                status="parse_error",
                                content="",
                                error=repr(error),
                                checked_at=now(),
                            )
                        db.execute(
                            "INSERT OR REPLACE INTO results(article_key,payload) VALUES (?,?)",
                            (
                                key,
                                json.dumps(
                                    dict(article=row, result=result),
                                    ensure_ascii=False,
                                    default=str,
                                ),
                            ),
                        )
                        db.execute(
                            "UPDATE queue SET status=? WHERE article_key=?", (result["status"], key)
                        )
                        db.commit()
                        completed += 1
                        if queues[host]:
                            heapq.heappush(heap, (queues[host][0][0], host))
                    if time.monotonic() - last >= 5:
                        export(db)
                        report("running")
                        last = time.monotonic()
                promote_summaries(db)
                export(db)
                report("paused" if (HOME / "STOP").exists() else "complete")
        finally:
            db.close()
        if args.publish and not (HOME / "STOP").exists():
            from scripts.maintenance.publish_accident_bodies import main as publish

            publish()


if __name__ == "__main__":
    main()
