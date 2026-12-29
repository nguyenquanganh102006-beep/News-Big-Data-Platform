"""Prepare immutable daily inputs from local Bronze. Never read benchmark datasets."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

from news_platform.common.bronze_layout import entries
from news_platform.common.local_orc import num_rows, read_table
from news_platform.config.article_sources import ARTICLE_LANGUAGES
from news_platform.preprocessing.history_urls import invalid_history_url
from news_platform.preprocessing.rss_generic import parse_rss_date
from news_platform.preprocessing.utils import dedup_make_article_key, dedup_normalize_article_url

from .history_layout import ROOT as OUT

MIGRATION = Path("data_artifacts/orc_migration/manifest.jsonl")
ROOTS = [
    Path("data/bronze"),
    Path("../news_history_50k/data/bronze"),
    Path("data_artifacts/english_crawl/unvalidated_rss_probe"),
]
DOMAINS = {}
for config in ("publisher_feeds.json", "english_publisher_feeds.json"):
    for publisher in json.loads((Path("src/news_platform/config") / config).read_bytes()):
        if publisher.get("status") not in ("alias", "foreign_language"):
            domain = publisher["domain"]
            DOMAINS.setdefault(domain, publisher.get("source") or domain)

MEDIA = re.compile(
    r"/(?:videos?|video-clip|videogallery|video-clips|photogallery|images|photos|gallery|watch|podcasts?)(/|$)|\.(?:m3u8|m4v|avi|wmv|mpg|aac|wav|ogg|flv|zip|woff2?|json)(/|$)",
    re.I,
)
FIELDS = "source title description content link pub_date language article_key crawled_at input_path input_sha256 input_ordinal".split()


@dataclass(frozen=True)
class Capture:
    # The original name identifies the observation in frozen ledgers, even
    # after the payload has been placed in a content-addressed partition.
    original: Path
    physical: Path
    digest: str | None = None


def read(capture):
    raw = capture.physical.read_bytes()
    digest = sha256(raw).hexdigest()
    if capture.digest is not None and digest != capture.digest:
        raise ValueError(f"Bronze checksum mismatch: {capture.physical}")
    table = None if capture.original.stem == "discovered" else read_table(raw)
    rows = num_rows(raw) if table is None else table.num_rows
    return capture.original, digest, rows, table


def bronze_captures(root, *, supplement=False):
    """Route by the original path, keeping queued supplements out of the baseline."""
    pattern = "*/supplement_*" if supplement else "**/*"
    captures = {}
    migrated = set()
    # The publisher journals each move before the physical rename. Snapshot the
    # directory first so a newer shard cannot outrun the index we read.
    files = [p for p in root.glob(pattern) if p.suffix.lower() in (".orc", ".parquet")]
    if root == ROOTS[0] or (supplement and root.parent.name == "supplement"):
        bronze = root.parent.parent if supplement else root
        base = root.absolute()
        for original, physical, digest in entries(bronze):
            if not supplement:
                migrated.add(physical)
            if not original.is_relative_to(base):
                continue
            relative = original.relative_to(base)
            if supplement:
                if len(relative.parts) != 2 or not relative.match(pattern):
                    continue
            elif relative.parts[0] == "supplement":
                continue
            logical = root / relative
            capture = Capture(logical, physical, digest)
            if captures.setdefault(logical, capture) != capture:
                raise ValueError(f"Conflicting Bronze manifests: {logical}")
    for path in files:
        if migrated and path.absolute() in migrated:
            continue
        if root == ROOTS[0] and re.fullmatch(r"[a-f0-9]{64}\.orc", path.name):
            raise ValueError(f"Unindexed Bronze partition: {path}")
        if not supplement and root == ROOTS[0] and path.relative_to(root).parts[0] == "supplement":
            continue
        if path in captures:
            if not path.exists():
                continue
            raise ValueError(f"Ambiguous Bronze capture: {path}")
        captures[path] = Capture(path, path)
    return [captures[p] for p in sorted(captures)]


def current_sources(ledger, captures):
    """Resolve migrated files without changing a frozen ledger's original provenance."""
    present = {capture.original.as_posix(): capture.digest for capture in captures}
    for name in present:
        if name.endswith(".orc") and name.removesuffix(".orc") + ".parquet" in present:
            raise ValueError(f"Ambiguous Bronze source during migration: {name}")
        if name in ledger and present[name] and present[name] != ledger[name]:
            raise ValueError(f"Bronze manifest does not match source ledger: {name}")
    aliases = {
        name: name.removesuffix(".parquet") + ".orc"
        for name in ledger
        if name.endswith(".parquet") and name not in present
    }
    if not aliases:
        return ledger
    resolved = ledger.copy()
    if MIGRATION.is_file():
        with MIGRATION.open(encoding="utf8") as stream:
            for line in stream:
                entry = json.loads(line)
                source = entry["source"]
                if source not in aliases:
                    continue
                target = aliases[source]
                if entry["target"] != target or entry["source_sha256"] != ledger[source]:
                    raise ValueError(f"Migration does not match source ledger: {source}")
                if target not in present or target in ledger:
                    raise ValueError(f"Missing or ambiguous migrated file: {target}")
                if present[target] and present[target] != entry["target_sha256"]:
                    raise ValueError(f"Bronze manifest does not match migration: {target}")
                resolved.pop(source)
                resolved[target] = entry["target_sha256"]
                del aliases[source]
    if aliases:
        raise ValueError(f"Missing source or unverified ORC migration: {next(iter(aliases))}")
    return resolved


def prepare(row, fallback, now):
    source = row.get("source") or DOMAINS.get(row.get("source_domain"), fallback)
    if source not in ARTICLE_LANGUAGES:
        return "unknown_source"
    title = str(row.get("title") or "").strip()
    if not title:
        return "missing_title"
    url = (row.get("link") or row.get("url") or "").strip()
    reason = invalid_history_url(url)
    if reason:
        return reason
    parts = urlsplit(url)
    if MEDIA.search(parts.path):
        return "media"
    if parts.hostname in ("localhost", "example.org", "example.com") or "/phase7-" in parts.path:
        return "fixture"
    stamp = parse_rss_date(row.get("pub_date") or row.get("published_at"))
    if not stamp or stamp > now or stamp.year < 1990:
        return "invalid_pub_date"
    observed = parse_rss_date(
        row.get("crawled_at") or row.get("collected_at") or row.get("system_created_at")
    )
    key = dedup_make_article_key(source, dedup_normalize_article_url(url))
    return (
        source,
        title,
        str(row.get("description") or ""),
        str(row.get("content") or "").strip(),
        url,
        stamp.isoformat(),
        ARTICLE_LANGUAGES[source],
        key,
        (observed or stamp).isoformat(),
    )


def atomic(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf8")
    tmp.replace(path)


def main():
    checkpoint = OUT / "status.json"
    inventory_path = OUT / "inventory.json"
    if checkpoint.is_file() and inventory_path.is_file():
        # Daily Parquet shards are part of the pinned worker's operation IDs.
        # Re-exporting them under new paths would invalidate existing receipts.
        frozen = json.loads(inventory_path.read_bytes())
        checksum = sha256(json.dumps(frozen, sort_keys=True).encode()).hexdigest()
        if checksum != json.loads(checkpoint.read_bytes())["inventory_sha256"]:
            raise ValueError("Inventory does not match the active checkpoint")
        print("Using frozen history inventory. Queue new crawl files via supplement_queue.")
        return
    (OUT / "input").mkdir(exist_ok=True, parents=True)
    db = sqlite3.connect(OUT / "local.sqlite", timeout=120)
    db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;
        PRAGMA cache_size=-131072;
        PRAGMA temp_store=FILE;
        CREATE TABLE IF NOT EXISTS candidates (
          source,title,description,content,link,pub_date,language,article_key TEXT PRIMARY KEY,
          crawled_at,input_path,input_sha256,input_ordinal,day,has_body,has_description);
        CREATE TABLE IF NOT EXISTS inputs(path TEXT PRIMARY KEY, sha, n, valid, reasons);
    """)
    files = [
        (capture, capture.original.relative_to(root).parts[0])
        for root in ROOTS
        for capture in bronze_captures(root)
    ]
    known = current_sources(dict(db.execute("SELECT path,sha FROM inputs")), (p for p, _ in files))
    if known.keys() - {p.original.as_posix() for p, _ in files}:
        raise ValueError("Previously inventoried file missing")
    now = datetime.now(timezone.utc)
    print("Files", len(files), flush=True)
    import sys

    pending = (
        [(p, f) for p, f in files if p.original.as_posix() not in known]
        if "--resume-immutable" in sys.argv
        else files
    )
    print("Remaining", len(pending), flush=True)
    with ThreadPoolExecutor(8) as pool:
        for i in range(0, len(pending), 64):
            group = pending[i : i + 64]
            for (_, fallback), (path, sha, n, table) in zip(
                group, pool.map(read, [item[0] for item in group])
            ):
                name = path.as_posix()
                if name in known:
                    if known[name] != sha:
                        raise ValueError(f"Source changed: {name}")
                    continue
                excluded, count = Counter(), 0
                if table is None:
                    excluded["discovery_only"] += n
                else:
                    for block in table.to_batches(max_chunksize=1024):
                        rows = []
                        for record in block.to_pylist():
                            item = prepare(record, fallback, now)
                            if isinstance(item, str):
                                excluded[item] += 1
                            else:
                                rows.append(
                                    (
                                        *item,
                                        name,
                                        sha,
                                        count,
                                        item[5][:10],
                                        bool(item[3]),
                                        bool(item[2]),
                                    )
                                )
                            count += 1
                        # Keep a complete capture over a title-only observation, then prefer the newest one.
                        db.executemany(
                            """INSERT INTO candidates VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                            ON CONFLICT(article_key) DO UPDATE SET
                            (source,title,description,content,link,pub_date,language,crawled_at,input_path,input_sha256,input_ordinal,day,has_body,has_description)
                            = (excluded.source,excluded.title,excluded.description,excluded.content,excluded.link,excluded.pub_date,
                               excluded.language,excluded.crawled_at,excluded.input_path,excluded.input_sha256,excluded.input_ordinal,
                               excluded.day,excluded.has_body,excluded.has_description)
                            WHERE (excluded.has_body,excluded.has_description,excluded.crawled_at,excluded.input_path,excluded.input_ordinal)
                            > (has_body,has_description,crawled_at,input_path,input_ordinal)""",
                            rows,
                        )
                db.execute(
                    "INSERT INTO inputs VALUES (?,?,?,?,?)",
                    (name, sha, n, n - sum(excluded.values()), json.dumps(excluded)),
                )
            db.commit()
            if i % 1024 == 0:
                print(
                    "Scanned",
                    len(files) - len(pending) + i + len(group),
                    len(files),
                    datetime.now().isoformat(),
                    flush=True,
                )
    db.execute("CREATE INDEX IF NOT EXISTS utc_day ON candidates(day)")
    db.commit()
    physical, valid = db.execute("SELECT SUM(n),SUM(valid) FROM inputs").fetchone()
    reasons = Counter()
    for (data,) in db.execute("SELECT reasons FROM inputs"):
        reasons.update(json.loads(data))
    daily = dict(db.execute("SELECT day,count(*) FROM candidates GROUP BY day ORDER BY day DESC"))
    sources, languages = {}, {}
    for language, n, src in db.execute(
        "SELECT language,count(*),count(distinct source) FROM candidates GROUP BY language"
    ):
        sources[language], languages[language] = src, n
    body = db.execute("SELECT SUM(has_body) FROM candidates").fetchone()[0]
    inventory = dict(
        physical_rows=physical,
        valid_rows=valid,
        unique_articles=sum(daily.values()),
        missing_content=sum(daily.values()) - body,
        with_content=body,
        sources=sources,
        languages=languages,
        earliest=min(daily),
        latest=max(daily),
        daily=daily,
        excluded=dict(reasons),
        roots=[str(r) for r in ROOTS],
        files=len(files),
    )
    assert valid + sum(reasons.values()) == physical
    print({k: v for k, v in inventory.items() if k != "daily"}, flush=True)
    atomic(OUT / "inventory.ready.json", inventory)
    for day, n in daily.items():
        target = OUT / "input" / f"{day}.parquet"
        tmp = target.with_suffix(".tmp")
        with pq.ParquetWriter(
            tmp,
            pa.schema([(f, pa.string() if f != "input_ordinal" else pa.int64()) for f in FIELDS]),
        ) as writer:
            cursor = db.execute(
                "SELECT * FROM candidates WHERE day=? ORDER BY pub_date,article_key", (day,)
            )
            while rows := cursor.fetchmany(1024):
                writer.write_table(pa.Table.from_pylist([dict(zip(FIELDS, row)) for row in rows]))
        if pq.read_metadata(tmp).num_rows != n:
            raise ValueError(day)
        tmp.replace(target)
    atomic(OUT / "inventory.json", inventory)
    db.close()


if __name__ == "__main__":
    main()
