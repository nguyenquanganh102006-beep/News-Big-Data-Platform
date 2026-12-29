"""Export structured simulation results without source articles or payloads."""

import json
from hashlib import sha256
from pathlib import Path

import polars as pl
from pymongo import MongoClient

FIELDS = {
    "articles": "article_key source published_at country region province city incident_date language fatalities injuries revision simulation",
    "events": "event_id anchor_article_key country region province city incident_date first_published_at last_published_at languages total_fatalities total_injuries article_count revision simulation",
    "links": "article_key event_id decision match_score revision simulation",
    "reviews": "review_id article_key reasons status revision simulation scenario",
}


def main():
    destination = Path("docs/simulation/results")
    destination.mkdir(parents=True, exist_ok=True)
    summary = {}
    with MongoClient("mongodb://127.0.0.1:27027/?directConnection=true") as client:
        db = client.phase7_live
        with client.start_session(snapshot=True) as session:
            for name, fields in FIELDS.items():
                collection = db["canonical_sim_" + name]
                projection = dict.fromkeys(fields.split(), 1)
                projection["_id"] = 0
                rows = list(collection.find({}, projection, session=session).sort("_id", 1))
                if not rows:
                    raise ValueError(f"No simulation results in {collection.name}")
                path = destination / f"{name}.parquet"
                pl.DataFrame(rows, infer_schema_length=None).write_parquet(path)
                summary[name] = {"rows": len(rows), "sha256": sha256(path.read_bytes()).hexdigest()}
    (destination / "manifest.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
