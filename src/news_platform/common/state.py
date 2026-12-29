"""Reconcile Bronze captures in memory. MongoDB owns durable revision and replay state."""

import hashlib
import re

from news_platform.streaming.pipeline import clean_article
from news_platform.streaming.relay import normalized_bronze
from news_platform.matching.adapter import json_text
from news_platform.preprocessing.rss_generic import parse_rss_date


CORE = ("source", "title", "description", "content", "link", "pub_date")


def signature(row):
    return hashlib.sha256(json_text({key: row.get(key) or "" for key in CORE}).encode()).hexdigest()


def observed_at(raw, reference):
    value = raw.get("crawled_at") or raw.get("collected_at") or raw.get("system_created_at")
    if not value:
        match = re.search(r"/(\d{8}_\d{6})", reference)
        if match:
            from datetime import datetime

            value = datetime.strptime(match.group(1), "%Y%m%d_%H%M%S")
    # Publication can move backwards in a correction. Without capture metadata,
    # use delivery order instead of treating a corrected date as a stale crawl.
    return parse_rss_date(value)


def normalize_capture(raw, reference):
    """Return the same normalized observation for a relay message or an ORC row."""
    clean = clean_article(normalized_bronze(raw))
    captured = observed_at(raw, reference)
    row = {name: clean.get(name) for name in (*CORE, "article_key", "normalized_url", "language")}
    row["pub_date"] = clean["pub_date"].isoformat()
    row["content"] = row.get("content") or ""
    row["_bronze_observed_at"] = captured.isoformat() if captured else None
    row["_body_observed_at"] = row["_bronze_observed_at"] if row["content"] else None
    # Retain canonical column order used by existing Silver exports.
    return dict(sorted(row.items()))


def merge_capture(row, previous):
    """An older full article can supply a missing body without rolling back the headline."""
    if not previous:
        return row
    if previous["article_key"] != row["article_key"]:
        raise ValueError("Cannot merge observations for different articles")
    earlier = parse_rss_date(previous.get("_bronze_observed_at"))
    captured = parse_rss_date(row["_bronze_observed_at"])
    if earlier and captured and captured < earlier:
        result = dict(previous, language=row["language"])
        if row["content"] and not previous.get("content"):
            result.update(content=row["content"], _body_observed_at=row["_body_observed_at"])
        return result
    if not row["content"]:
        return dict(
            row,
            content=previous.get("content") or "",
            _body_observed_at=previous.get("_body_observed_at"),
        )
    return row


def window_rows(medallion, manifests):
    """Keep one observation per key for the frozen window in manifest/ordinal order."""
    latest = {}
    for path, manifest in manifests:
        for ordinal, article in enumerate(medallion.rows(manifest)):
            reference = f"{path}#{ordinal}"
            try:
                row = normalize_capture(article, reference)
                key = row["article_key"]
                latest[key] = merge_capture(row, latest.get(key))
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError(f"Malformed Bronze observations: {reference}") from error
    ordered = []
    for key in sorted(latest):
        row = latest.pop(key)
        row["input_fingerprint"] = signature(row)
        ordered.append(row)
    return ordered
