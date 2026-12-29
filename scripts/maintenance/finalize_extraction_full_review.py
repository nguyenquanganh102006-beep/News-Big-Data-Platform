"""Reproduce the offline 2026-11-29 audit; never publish to Gold.

Manual findings are bound to frozen article keys and text hashes. They are
audit evidence, not rules injected into the production extractor.
"""

import csv
import json
from collections import Counter
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))
from scripts.maintenance.audit_bilingual_extraction import run
import polars as pl

AUDIT = ROOT / "data_artifacts/extraction_full_review_20261129"
OUTPUT = ROOT / "data/silver/extraction_full_review_20261129_release"
FIELDS = [
    "fatalities",
    "injuries",
    "country",
    "region",
    "city",
    "province",
    "district",
    "ward",
    "road",
    "location_text",
    "incident_date",
    "incident_time_text",
    "vehicles",
    "incident_types",
]

# Partial, manually adjudicated development checks. Audit IDs refer only to
# the frozen queues; production code must never depend on these IDs.
CHECKS = {
    "en": {
        14: {"injuries": 4},
        34: {"injuries": 1},
        36: {"fatalities": 1, "injuries": None},
        69: {"fatalities": 1, "injuries": 2},
        74: {"injuries": None},
        136: {"fatalities": 1, "injuries": 1},
        141: {"fatalities": 4, "injuries": 1},
        142: {"fatalities": 4, "injuries": 1},
        152: {"fatalities": 3, "injuries": 4},
        162: {"injuries": None},
        167: {"fatalities": 1, "injuries": None},
        169: {"fatalities": 1},
        197: {"fatalities": 1, "injuries": None},
        204: {"injuries": None},
    },
    "vi": {
        3: {"fatalities": 1, "injuries": 1},
        21: {"fatalities": 1, "injuries": None},
        24: {"fatalities": 1},
        28: {"fatalities": 1},
        40: {"fatalities": 1},
        71: {"fatalities": 1, "injuries": None},
        84: {"fatalities": 3, "injuries": 1},
        122: {"fatalities": None},
        136: {"fatalities": 2},
        182: {"fatalities": 3, "injuries": 10},
        185: {"injuries": 0},
        199: {"fatalities": 1},
        205: {"fatalities": 1},
        208: {"injuries": None},
        214: {"fatalities": 4, "injuries": None},
        274: {"injuries": None},
        307: {"fatalities": 1, "injuries": 1},
        311: {"fatalities": 8, "injuries": 15},
        313: {"fatalities": 2, "injuries": 3},
        339: {"injuries": None},
        344: {"fatalities": 3},
        345: {"fatalities": None, "injuries": None},
        348: {"fatalities": 10, "injuries": 24},
        352: {"fatalities": 1, "injuries": 3},
        354: {"injuries": 1},
    },
}
from news_platform.common.local_orc import read_frame


def main():
    summaries = {}
    ledger, checks, failures = [], [], []
    for language in ("en", "vi"):
        summaries[language] = run(AUDIT / f"{language}_queue.parquet", OUTPUT / language)
        before = pl.read_parquet(AUDIT / f"{language}_queue.parquet").to_dicts()
        after = read_frame(OUTPUT / language / "extracted.orc").to_dicts()
        sources = json.loads((AUDIT / f"{language}_queue.json").read_text(encoding="utf-8"))
        notes = json.loads(
            (AUDIT / f"{language}_manual_review_notes.json").read_text(encoding="utf-8")
        )
        assert len(before) == len(after) == len(notes)
        for old, new, source, note in zip(before, after, sources, notes):
            assert (
                old["article_key"]
                == new["article_key"]
                == note["article_key"]
                == source["article_key"]
            )
            expected = CHECKS[language].get(old["audit_id"], {})
            for field, value in expected.items():
                check = {
                    "article_key": old["article_key"],
                    "language": language,
                    "audit_id": old["audit_id"],
                    "title": old["title"],
                    "input_sha256": source["input_sha256"],
                    "field": field,
                    "expected": value,
                    "actual": new[field],
                    "passed": new[field] == value,
                    "basis": "Manually adjudicated saved text; partial development check, not held out.",
                }
                checks.append(check)
                if not check["passed"]:
                    failures.append(check)
            changed = {
                field: {"before": old.get(field), "after": new.get(field)}
                for field in FIELDS
                if old.get(field) != new.get(field)
            }
            flags = new["review_reasons"]
            special = None
            if language == "vi" and old["audit_id"] == 324:
                special = (
                    "Source contamination suspected: injured truck driver P.V.T. in main text, "
                    "but final paragraph introduces a deceased tractor-trailer driver and another injured identity. "
                    "Automatic fatalities=1 is NOT adjudicated as correct; hold casualty facts for source verification."
                )
            state = (
                "source_verification_required"
                if special
                else "scope_excluded"
                if "upstream_scope_excluded" in flags
                else "multiple_events_hold"
                if "multiple_events_in_article" in flags
                else "partial_field_checks_passed"
                if expected and all(new[k] == v for k, v in expected.items())
                else "followup_notes_retained"
                if note["issues"]
                else "no_issue_in_reviewed_context"
            )
            ledger.append(
                {
                    "article_key": old["article_key"],
                    "language": language,
                    "audit_id": old["audit_id"],
                    "title": old["title"],
                    "input_sha256": source["input_sha256"],
                    "review_basis": note["review_basis"],
                    "status": state,
                    "original_issues": note["issues"],
                    "changes": changed,
                    "review_reasons": flags,
                    "manual_source_warning": special,
                    "automatic_facts": {k: new.get(k) for k in FIELDS},
                }
            )
    # Preserve prior references and explicitly correct the incomplete Huntley
    # headline-only reference using the saved body (child AND adult woman).
    prior = []
    for name in (
        "english_manual_field_annotations.json",
        "english_additional_rss_annotations.json",
    ):
        prior.extend(
            json.loads(
                (ROOT / "data_artifacts/bilingual_extraction_20261129" / name).read_text(
                    encoding="utf-8"
                )
            )
        )
    english = {
        row["article_key"]: row for row in read_frame(OUTPUT / "en/extracted.orc").to_dicts()
    }
    huntley = next(
        row["article_key"] for row in ledger if row["language"] == "en" and row["audit_id"] == 69
    )
    for reference in prior:
        if reference["article_key"] == huntley:
            reference["expected"]["injuries"] = 2
            reference["correction_basis"] = (
                "Saved body: A child and an adult woman were injured; older headline-only reference was incomplete."
            )
        actual = english[reference["article_key"]]
        for field, value in reference["expected"].items():
            item = {
                "article_key": reference["article_key"],
                "field": field,
                "expected": value,
                "actual": actual[field],
                "passed": value == actual[field],
                "basis": "Earlier partial development reference, rechecked.",
            }
            checks.append(item)
            if not item["passed"]:
                failures.append(item)
    (AUDIT / "prior_references_corrected.json").write_text(
        json.dumps(prior, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (AUDIT / "article_review_ledger.json").write_text(
        json.dumps(ledger, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    (AUDIT / "adjudicated_field_checks.json").write_text(
        json.dumps(checks, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    with (AUDIT / "article_review_ledger.csv").open(
        "w", newline="", encoding="utf-8-sig"
    ) as handle:
        writer = csv.DictWriter(handle, fieldnames=list(ledger[0]))
        writer.writeheader()
        for row in ledger:
            writer.writerow(
                {
                    k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                    for k, v in row.items()
                }
            )
    summary = {
        "articles": len(ledger),
        "languages": dict(Counter(r["language"] for r in ledger)),
        "articles_with_changed_fields": sum(bool(r["changes"]) for r in ledger),
        "articles_with_changed_casualties": sum(
            any(k in r["changes"] for k in ("fatalities", "injuries")) for r in ledger
        ),
        "statuses": dict(Counter(r["status"] for r in ledger)),
        "partial_development_field_checks": len(checks),
        "failed_checks": failures,
        "article_page_requests": 0,
        "gold_published": False,
        "limitations": [
            "All 563 titles/leads and displayed evidence reviewed; targeted saved-body followups, not every body paragraph.",
            "Field checks are development references, not a held-out accuracy estimate.",
            "Missing/approximate/conflicting facts remain unknown; null is not zero.",
            "Raw automatic output retains a source-contaminated Vietnamese article (audit 324); ledger explicitly requires verification.",
            "Original issue notes remain for followup; passing selected fields does not certify every field.",
        ],
        "outputs": summaries,
    }
    (AUDIT / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(
        json.dumps(
            {k: v for k, v in summary.items() if k != "outputs"}, ensure_ascii=False, indent=2
        )
    )
    if failures:
        raise SystemExit("Adjudicated reference mismatches; pointer was not updated.")


if __name__ == "__main__":
    main()
