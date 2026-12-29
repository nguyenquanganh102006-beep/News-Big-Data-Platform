"""Build a reviewable registry from saved live RSS evidence."""

import json
import re
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
AUDIT = ROOT / "data_artifacts/rss_audit"
LEGACY = {
    "vnexpress.net": "vnexpress",
    "vietnamplus.vn": "vietnamplus",
    "tuoitre.vn": "tuoitre",
    "dantri.com.vn": "dantri",
    "thanhnien.vn": "thanhnien",
    "baoxaydung.vn": "baoxaydung",
    "tienphong.vn": "tienphong",
}
ALIASES = {
    "baogiaothong.vn": "baoxaydung.vn",
    "amp.doisongphapluat.com.vn": "doisongphapluat.com.vn",
    "amp.laodong.vn": "laodong.vn",
    "tech.zingnews.vn": "lifestyle.zingnews.vn",
}


def rank(feed):
    url = feed["url"].lower()
    depth = urlsplit(url).path.count("/")
    return (
        0
        if re.search("giao-thong|giaothong", url)
        else 1
        if re.search("xa-hoi|xahoi|doi-song-xa-hoi", url)
        else 2
        if re.search("thoi-su", url)
        else 3
        if re.search("phap-luat", url)
        else 4,
        depth,
        url,
    )


def build():
    rows = []
    for domain in (ROOT / "docs/vietnam_publisher_domains_72.txt").read_text().splitlines():
        evidence = json.loads((AUDIT / (domain + ".json")).read_text(encoding="utf-8"))
        extra = AUDIT / "extra.json"
        if extra.exists():
            evidence["feeds"] += [
                f
                for f in json.loads(extra.read_text())
                if not f.get("failed") and urlsplit(f["url"]).hostname == domain
            ]
        row = {
            "domain": domain,
            "source": LEGACY.get(domain, domain.replace(".", "_")),
            "status": "unverified",
            "feeds": [],
            "article_hosts": [domain, "www." + domain],
            "checked_at": evidence["checked_at"],
            "reason": "No usable publisher news RSS found in live audit; not proof none exists.",
        }
        if domain in ALIASES:
            row.update(
                status="alias",
                canonical_domain=ALIASES[domain],
                reason="Duplicate or redirect; crawl canonical publisher once.",
            )
        elif domain.startswith(("fr.", "ja.", "ko.")) or domain == "lecourrier.vn":
            row.update(status="foreign_language", reason="Outside current Vietnamese NLP pipeline.")
        elif domain in ("home.vn", "voh.com.vn", "techz.vn"):
            row.update(
                reason="Discovered feeds are forum/podcast/specialist topics, not verified road news RSS."
            )
        else:
            feeds = []
            seen = set()
            for f in sorted(evidence["feeds"], key=rank):
                if not f["dated_entries"] or rank(f)[0] == 4 and len(feeds):
                    continue
                if re.search(
                    "quoc-te|the-gioi|the-thao|bong-da|suc-khoe|tham-my|podcast|dau-gia|bat-dong-san",
                    f["url"],
                ):
                    continue
                # Prefer aggregate society/current affairs/law feeds over their
                # education, policy and editorial subsections.
                if rank(f)[0] in (1, 2, 3) and re.search(
                    r"(xa-hoi|xahoi|thoi-su|phap-luat)/|thoi-su-(binh-luan|quoc-te)", f["url"]
                ):
                    continue
                signature = tuple(f["sample_links"])
                if signature in seen:
                    continue
                hosts = {urlsplit(u).hostname for u in f["sample_links"]}
                if not hosts.intersection({domain, "www." + domain, "znews.vn"}):
                    continue
                seen.add(signature)
                feeds.append(f["url"])
                if len(feeds) == 3:
                    break
            if feeds:
                row.update(
                    status="active",
                    feeds=feeds,
                    reason="Live RSS/Atom parsed with dated entries and publisher article links.",
                )
                if domain == "lifestyle.zingnews.vn":
                    row["article_hosts"] += ["znews.vn", "www.znews.vn"]
        rows.append(row)
    (ROOT / "src/news_platform/config/publisher_feeds.json").write_text(
        json.dumps(rows, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return rows


if __name__ == "__main__":
    from collections import Counter

    print(Counter(r["status"] for r in build()))
