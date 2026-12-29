"""Audit publisher-owned RSS; never execute code from feeds or pages."""

import json
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import feedparser
import requests
from bs4 import BeautifulSoup

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data_artifacts/rss_audit"


def audit(domain):
    session = requests.Session()
    session.headers["User-Agent"] = "Mozilla/5.0 (compatible; NewsPlatform RSS audit)"
    tested, found, pages = set(), [], []

    def fetch(url):
        try:
            r = session.get(url, timeout=(4, 7))
            if r.status_code != 200 or len(r.content) > 4000000:
                return None
            return r
        except requests.RequestException:
            return None

    def check(url):
        if url in tested:
            return
        tested.add(url)
        r = fetch(url)
        if r is None:
            return
        f = feedparser.parse(r.content)
        if f.get("version") and f.entries:
            links = [e.get("link", "") for e in f.entries]
            found.append(
                {
                    "url": url,
                    "final_url": r.url,
                    "title": f.feed.get("title"),
                    "entries": len(f.entries),
                    "sample_links": links[:3],
                    "language": f.feed.get("language"),
                    "dated_entries": sum(
                        bool(e.get("published") or e.get("updated")) for e in f.entries
                    ),
                }
            )
        else:
            pages.append((r.url, r.content))

    for path in ["/", "/rss", "/rss.html", "/rss.htm", "/rss.xml", "/rss.aspx", "/rss-feeds.html"]:
        check("https://" + domain + path)
    candidates = []
    for base, content in pages:
        soup = BeautifulSoup(content, "html.parser")
        for node in soup.select("a[href],link[href]"):
            href = urljoin(base, node["href"])
            if urlsplit(href).hostname not in (domain, "www." + domain):
                continue
            if re.search(
                r"\.rss(?:$|\?)|/rss/|/feed(?:/|$)|rss\.aspx|rss\.ashx|rss\.html", href, re.I
            ):
                candidates.append(href)
    candidates += [
        "https://" + domain + p
        for p in [
            "/rss/thoi-su.rss",
            "/thoi-su.rss",
            "/rss/home.rss",
            "/rss/home",
            "/rss",
            "/feed/",
        ]
    ]
    candidates = list(dict.fromkeys(candidates))

    def rank(u):
        return (
            0
            if re.search("giao-thong|giaothong|an-toan", u)
            else 1
            if re.search("thoi-su|xa-hoi|xahoi|phap-luat", u)
            else 2,
            u,
        )

    for u in sorted(candidates, key=rank)[:24]:
        check(u)
    result = {
        "domain": domain,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "feeds": found,
        "tested": sorted(tested),
    }
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / (domain + ".json")).write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(domain, len(found), flush=True)
    return result


if __name__ == "__main__":
    domains = (ROOT / "docs/vietnam_publisher_domains_72.txt").read_text().splitlines()
    domains = [d for d in domains if not (OUT / (d + ".json")).exists()]
    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(audit, domains))
    results = [
        json.loads((OUT / (d + ".json")).read_text(encoding="utf-8"))
        for d in (ROOT / "docs/vietnam_publisher_domains_72.txt").read_text().splitlines()
    ]
    (OUT / "all.json").write_text(
        json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8"
    )
