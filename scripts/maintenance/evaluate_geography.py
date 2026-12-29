"""Re-extract confirmed English reports into an isolated, reviewable trial."""

import json
import hashlib
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
import polars as pl
from news_platform.common.config import atomic_json
from news_platform.common.local_orc import write_frame
from news_platform.extraction.accident import extract_accident
from news_platform.matching.adapter import prepare_article


def english_reports(db):
    """Read only confirmed English extraction documents from the same Gold revision."""
    with db.client.start_session(snapshot=True) as session:
        head = db.head.find_one({"_id": "gold"}, {"revision": 1}, session=session)
        if head is None:
            raise RuntimeError("Gold is not initialized")
        rows = list(
            db.extracted.find(
                {"language": "en", "accident_label": "accident", "is_duplicate": False},
                {"_id": 0, "revision": 0},
                session=session,
            )
        )
    if not rows:
        raise ValueError("No confirmed English accident reports in this Gold revision")
    return head["revision"], rows


def main():
    from news_platform.dashboard.merged import database

    db = database()
    revision, scope = english_reports(db)
    home = (
        ROOT
        / "data_artifacts/geography_review"
        / datetime.now(timezone.utc).strftime("trial_%Y%m%d_%H%M%S")
    )
    home.mkdir(parents=True)
    from dataclasses import asdict

    outputs = []
    changes = []
    counts = Counter()
    decisions = Counter()
    for index, row in enumerate(scope, 1):
        result = extract_accident(
            row["title"],
            row.get("description"),
            row.get("content"),
            language="en",
            published_at=row.get("pub_date") or row.get("published_at"),
            source=row.get("source"),
        )
        extracted = asdict(result)
        extracted["evidence_json"] = json.dumps(extracted.pop("evidence"), ensure_ascii=False)
        updated = {**row, **extracted}
        outputs.append(updated)
        counts["method_" + str(result.country_method or "unknown")] += 1
        if row.get("country") is None:
            counts["country_missing_before"] += 1
            counts["country_recovered" if result.country else "country_still_missing"] += 1
        else:
            counts["known_country_before"] += 1
            if row["country"] != result.country:
                counts["known_country_changed"] += 1
        new = prepare_article(updated, reference=f"geography_trial:{index}")
        decisions.update(new["reasons"])
        if any(row.get(field) != updated.get(field) for field in ("country", "region", "city")):
            changes.append(
                dict(
                    article_key=row["article_key"],
                    title=row["title"],
                    link=row["link"],
                    description=row.get("description"),
                    content=row.get("content"),
                    before={field: row.get(field) for field in ("country", "region", "city")},
                    after={field: updated.get(field) for field in ("country", "region", "city")},
                    evidence=result.evidence,
                    matching_blockers=new["reasons"],
                )
            )
        if index % 100 == 0:
            print(f"[Geography trial] {index}/{len(scope)}", flush=True)
    write_frame(pl.DataFrame(outputs, infer_schema_length=None), home / "extracted.orc")
    (home / "changes.jsonl").write_text(
        "".join(json.dumps(v, ensure_ascii=False, default=str) + "\n" for v in changes),
        encoding="utf-8",
    )
    summary = dict(
        input_snapshot={"database": db.name, "revision": revision},
        reports=len(scope),
        counts=dict(counts),
        matching_blockers=dict(decisions),
        changed_geography=len(changes),
        published=False,
        output=str(home),
        code_sha256={
            name: hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
            for name in (
                "src/news_platform/extraction/geography.py",
                "src/news_platform/extraction/english.py",
                "src/news_platform/config/geonames_admin1.json",
                "src/news_platform/config/geonames_supplement.json",
                "src/news_platform/extraction/publisher_country.py",
                "src/news_platform/config/publisher_countries.json",
            )
        },
    )
    atomic_json(home / "summary.json", summary)
    atomic_json(ROOT / "data_artifacts/geography_review/latest_trial.json", summary)
    print(json.dumps(summary, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
