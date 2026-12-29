"""Freeze nested B1 M/L RSS workloads and verify the historical Phase 7 S.

Run from the repository root with PYTHONPATH=src. The reference Silver and
Gold exports are joined AFTER selection, never included in Bronze messages.
"""
import argparse
from collections import Counter
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path

from phase7.prepare_rss_fixture import prepare
from phase7.relay import normalized_bronze
from preprocessors.rss_generic import parse_rss_date


S_SHA = "f2c6e3c663039262089519664d07c445608321f142b9ba20be70a41526d6da07"
REFERENCE = "20261201_101702_b5297a0d"
DATES = ("20261129", "20261201")


def frozen(path, content):
    if path.exists():
        if path.read_bytes() != content:
            raise ValueError(f"Refusing to overwrite different fixture {path}")
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("xb") as out:
            out.write(content)


def inputs(bronze):
    import polars as pl

    registry = json.loads(Path("src/config/english_publisher_feeds.json").read_bytes())
    mapping = {r["domain"]: r.get("source") or r["domain"] for r in registry}
    paths = [path for day in DATES for pattern in (f"*/{day}*.parquet", f"english/rss/{day}*/*.parquet")
             for path in bronze.glob(pattern)]
    rows, rejected = [], Counter()
    digest = sha256()
    for path in sorted(paths, key=lambda p: p.as_posix().lower()):
        relative = path.relative_to(bronze).as_posix()
        digest.update(relative.encode() + b"\0" + sha256(path.read_bytes()).digest())
        english = relative.startswith("english/rss/")
        source = mapping.get(path.stem, path.stem) if english else path.parent.name
        for ordinal, row in enumerate(pl.read_parquet(path).iter_rows(named=True)):
            observed = parse_rss_date(row.get("collected_at") or row.get("system_created_at"))
            published = parse_rss_date(row.get("pub_date") or row.get("published_at"))
            if not observed or not published:
                rejected["invalid_timestamp"] += 1
                continue
            try:
                article = normalized_bronze(dict(
                    row, source=source, link=row.get("link") or row.get("url"),
                    pub_date=published.isoformat(), system_created_at=observed.isoformat(),
                ))
            except (ValueError, TypeError) as exc:
                rejected[type(exc).__name__] += 1
                continue
            rows.append((observed, relative, ordinal, article))
    rows.sort(key=lambda item: item[:3])
    return [item[3] for item in rows], {
        "capture_dates": DATES, "files": len(paths), "paths_and_sha256_digest": digest.hexdigest(),
        "accepted": len(rows), "rejected": dict(rejected),
    }


def select(rows, count):
    # All observations of a selected key survive, including older versions.
    if count < 1:
        raise ValueError("Expected a positive key count")
    newest = {}
    for row in rows:
        key = row["article_key"]
        newest[key] = max(row["pub_date"], newest.get(key, ""))
    if len(newest) < count:
        raise ValueError("Insufficient distinct article keys")
    keys = set(sorted(newest, key=lambda key: (newest[key], key))[-count:])
    return [row for row in rows if row["article_key"] in keys]


def references(keys):
    import duckdb
    import polars as pl

    silver = Path("data/silver/bilingual") / REFERENCE
    gold = Path("data/gold/bilingual") / REFERENCE / "canonical.duckdb"
    labels = (pl.scan_parquet(silver / "catalog.parquet")
              .select("article_key", "accident_label").filter(pl.col("article_key").is_in(sorted(keys)))
              .collect())
    with duckdb.connect(str(gold), read_only=True, config={"threads": "1", "memory_limit": "128MB"}) as db:
        events = db.execute("SELECT article_key, event_id FROM canonical_event_articles").fetchall()
    return dict(labels.iter_rows()), dict(events)


def describe(rows, data, labels, events):
    keys = {r["article_key"] for r in rows}
    groups = Counter(events[key] for key in keys if key in events)
    # system_benchmark.publish partitions by UTC day and keeps row order within each partition.
    by_day = sorted(rows, key=lambda r: parse_rss_date(r["pub_date"]).date())
    times = [parse_rss_date(r["pub_date"]) for r in by_day]
    highest, late = times[0], 0
    for stamp in times:
        late += int(stamp < highest - timedelta(minutes=5))
        highest = max(stamp, highest)
    body = {(row["article_key"], row["title"], row["description"], row["content"]) for row in rows}
    texts = {(title, description, content) for _, title, description, content in body}
    return {
        "sha256": sha256(data).hexdigest(), "bytes": len(data), "unique_keys": len(keys),
        "observations": len(rows), "repeat_observations": len(rows) - len(keys),
        "distinct_additional_text_versions": len(body) - len(keys),
        "same_text_across_keys_excess": len(body) - len(texts),
        "source_count": len({r["source"] for r in rows}),
        "languages_observations": dict(sorted(Counter(r["language"] for r in rows).items())),
        "published_utc_min": min(times).isoformat(), "published_utc_max": max(times).isoformat(),
        "out_of_order_over_5min_after_partition": late,
        "key_labels": dict(sorted(Counter(labels.get(key) or "unknown" for key in keys).items())),
        "reference_event_count": len(groups),
        "reference_multi_article_events": sum(n > 1 for n in groups.values()),
        "reference_keys_in_multi_article_events": sum(n for n in groups.values() if n > 1),
    }


def generate(output, manifest):
    bronze = Path("data/bronze")
    small = output / "S.json"
    if not small.exists():
        prepare(bronze, small)
    payload = small.read_bytes()
    if sha256(payload).hexdigest() != S_SHA:
        raise ValueError("Historical S checksum mismatch")
    observations, provenance = inputs(bronze)
    fixtures = {"S": json.loads(payload), "M": select(observations, 5000), "L": select(observations, 10000)}
    labels, events = references({row["article_key"] for rows in fixtures.values() for row in rows})
    report = {
        "version": 1, "inputs_M_L": provenance, "reference_bilingual_export": REFERENCE,
        "selection": "S unchanged. M/L latest distinct keys by max UTC publication then key, all observations.",
        "order_M_L": "Ascending observed UTC, relative Bronze path, zero-based ordinal. Naive timestamps in Vietnam time.",
        "late_proxy": "B1 single burst sorted by UTC day, stable within day. Over 5 min behind running max. Not measured Flink watermark.",
        "scope": "Reference labels and event membership by distinct key from historical exports, not predictions or a correctness oracle.",
        "text_equality": "Exact (title, description, content) tuples. No classifier or L1 dedup is applied.",
        "datasets": {},
    }
    for name, rows in fixtures.items():
        if name != "S":
            payload = json.dumps(rows, ensure_ascii=False, allow_nan=False, sort_keys=True).encode()
            frozen(output / f"{name}.json", payload)
        report["datasets"][name] = describe(rows, payload, labels, events)
    frozen(manifest, (json.dumps(report, ensure_ascii=False, indent=2) + "\n").encode())
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data_artifacts/phase77"))
    parser.add_argument("--manifest", type=Path, default=Path("docs/phase7/phase77/datasets.json"))
    args = parser.parse_args()
    print(json.dumps(generate(args.output, args.manifest), indent=2))
