"""Trusted language registry for historical articles, separate from live RSS feeds."""

import json
from pathlib import Path
from .crawlers import RSS_SOURCES

ARTICLE_LANGUAGES = {name: row["language"] for name, row in RSS_SOURCES.items()}
for filename, language in [("publisher_feeds.json", "vi"), ("english_publisher_feeds.json", "en")]:
    for row in json.loads(Path(__file__).with_name(filename).read_text(encoding="utf-8")):
        if row.get("status") in ("alias", "foreign_language"):
            continue
        ARTICLE_LANGUAGES.setdefault(row.get("source") or row["domain"], language)


def source_language(source):
    try:
        return ARTICLE_LANGUAGES[source]
    except KeyError:
        raise ValueError(f"Unconfigured article source: {source}") from None
