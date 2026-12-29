"""Summarize durable crawler and Kafka checkpoints; never equate URLs with articles."""

from collections import Counter
import argparse
import json
import time
from scripts.maintenance.crawl_history_2026 import HOME, BRONZE, sources, atomic_json, now


def report(quiet=False):
    registry = sources()
    known = {row["domain"]: row for row in registry}
    rows = []
    for path in HOME.glob("*/progress.json"):
        row = json.loads(path.read_text(encoding="utf-8"))
        if row.get("domain") in known:
            row.setdefault("language", known[row["domain"]]["language"])
            rows.append(row)
    completed = HOME / "completed_sources.json"
    if completed.exists():
        seen = {row["domain"] for row in rows}
        for row in json.loads(completed.read_text(encoding="utf-8")):
            if row["domain"] in known and row["domain"] not in seen:
                row.setdefault("language", known[row["domain"]]["language"])
                rows.append(row)
    counts = Counter()
    for row in rows:
        counts.update(row.get("frontier", {}))
    pipeline_path = HOME / "pipeline/progress.json"
    value = dict(
        updated_at=now(),
        configured_sources=len(registry),
        configured_languages=dict(Counter(row["language"] for row in registry)),
        sources_with_progress=len(rows),
        sources_with_saved_articles=sum(row.get("articles_2026", 0) > 0 for row in rows),
        saved_2026_articles=sum(row.get("articles_2026", 0) for row in rows),
        invalid_resources_retained=sum(row.get("invalid_resources_retained", 0) for row in rows),
        saved_by_language={
            language: sum(
                row.get("articles_2026", 0) for row in rows if row["language"] == language
            )
            for language in ("vi", "en")
        },
        frontier_statuses=dict(counts),
        source_statuses=dict(Counter(row["status"] for row in rows)),
        bronze=str(BRONZE),
        coverage_claim="Accessible sitemap/RSS frontier only; blocked, missing, oversized or undiscoverable archives prevent an exhaustive-site claim.",
        pipeline=json.loads(pipeline_path.read_text()) if pipeline_path.exists() else None,
        sources=sorted(rows, key=lambda row: row["domain"]),
    )
    atomic_json(HOME / "summary.json", value)
    if not quiet:
        print(
            json.dumps(
                {k: v for k, v in value.items() if k not in ("sources", "pipeline")}, indent=2
            )
        )
    return value


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    while not (HOME / "STOP").exists():
        report(quiet=args.watch)
        if not args.watch:
            break
        time.sleep(30)
