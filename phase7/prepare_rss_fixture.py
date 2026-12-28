"""Reproduce the 1,000-row local RSS burst used on 28 December 2026."""
import argparse
from hashlib import sha256
import json
from pathlib import Path

import polars as pl

from phase7.relay import normalized_bronze
from preprocessors.rss_generic import parse_rss_date


def prepare(bronze, output):
    rows = {}
    for path in sorted(bronze.glob("*/20261201*.parquet"), key=lambda p: str(p).lower()):
        for raw in pl.read_parquet(path).to_dicts():
            raw.update(source=path.parent.name, language="vi")
            if not raw.get("pub_date") or not parse_rss_date(raw["pub_date"]):
                continue
            row = normalized_bronze(raw)
            rows[row["article_key"]] = row
    if len(rows) < 1000:
        raise ValueError("Missing local 1 December 2026 Bronze captures")
    payload = json.dumps(list(rows.values())[:1000], default=str, ensure_ascii=False).encode()
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("xb") as target:
        target.write(payload)
    return sha256(payload).hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze", type=Path, default=Path("data/bronze"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(prepare(args.bronze, args.output))
