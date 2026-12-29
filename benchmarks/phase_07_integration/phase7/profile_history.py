"""B4: freeze nested history selections, not streaming performance results."""
import argparse
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path

import polars as pl

from phase6.inventory import read
from phase7.profile_fixtures import S_SHA, frozen

CUTOFF = datetime(2026, 12, 1, tzinfo=timezone.utc)
LEVELS = {"small": 7, "medium": 90, "large": None}


def encoded(value):
    return (json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True,
                       separators=(",", ":")) + "\n").encode()


def fresh(payload):
    if sha256(payload).hexdigest() != S_SHA:
        raise ValueError("S checksum mismatch")
    rows = [r for r in json.loads(payload)
            if CUTOFF <= datetime.fromisoformat(r["pub_date"]) < CUTOFF + timedelta(days=1)]
    if not rows or len(rows) != len({r["article_key"] for r in rows}):
        raise ValueError("Expected distinct December 1 observations")
    return sorted(rows, key=lambda r: (r["pub_date"], r["article_key"]))


def select(frames, held_out, days):
    """Select by publication time, rejecting partial historical events in full."""
    catalog = frames["catalog"].select("article_key", "pub_date")
    articles = frames["articles"].select("article_key", "published_at")
    links = frames["links"].select("article_key", "event_id")
    events = frames["events"].select("event_id", "anchor_article_key", "article_count")
    reviews = frames["reviews"].select("article_key")
    extracted = frames["extracted"].select("article_key")
    for table in (catalog, articles, links, events, reviews, extracted):
        key = table.to_series()
        if key.null_count() or key.n_unique() != table.height:
            raise ValueError("Duplicate or missing snapshot identifier")
    members = links.group_by("event_id").len()
    if (members.height != events.height
            or events.join(members, on="event_id", how="inner")
            .filter(pl.col("article_count") == pl.col("len")).height != events.height
            or events.join(links, left_on=["event_id", "anchor_article_key"],
                           right_on=["event_id", "article_key"], how="anti").height):
        raise ValueError("Incomplete event membership")
    assigned = set(links["article_key"])
    pending = set(reviews["article_key"])
    if (assigned & pending or (assigned | pending) != set(articles["article_key"])
            or not (assigned | pending) <= set(catalog["article_key"])):
        raise ValueError("Gold assignment mismatch")

    def in_window(name):
        col = pl.col(name)
        upper = col < CUTOFF
        return upper if days is None else upper & (col >= CUTOFF - timedelta(days=days))

    valid = catalog.filter(in_window("pub_date") & ~pl.col("article_key").is_in(sorted(held_out)))
    invalid = articles.filter(~in_window("published_at").fill_null(False))
    valid = valid.join(invalid, on="article_key", how="anti")
    excluded = links.join(valid, on="article_key", how="anti").select("event_id")
    dropped = links.join(excluded, on="event_id", how="semi")
    valid = valid.join(dropped, on="article_key", how="anti")
    rows = {name: table.join(valid, on="article_key", how="semi").height
            for name, table in (("articles", articles), ("reviews", reviews),
                                ("links", links), ("extracted", extracted))}
    rows["catalog"] = valid.height
    rows["events"] = events.join(excluded, on="event_id", how="anti").height
    return valid.sort("pub_date", "article_key")["article_key"].to_list(), rows


def generate(folder, report):
    incoming = fresh((folder / "S.json").read_bytes())
    held_out = {r["article_key"] for r in incoming}
    frames, manifest = read()
    payload = encoded(incoming)
    frozen(folder / "B4-live.json", payload)
    plan = dict(status="selection_only", snapshot=manifest["snapshot_id"],
                snapshot_sha256=manifest["checksum"], cutoff_utc=CUTOFF.isoformat(),
                live_rows=len(incoming), live_sha256=sha256(payload).hexdigest(),
                reference_live_gold_keys=len(held_out.intersection(frames["articles"]["article_key"])),
                inventory=manifest["rows"], levels={})
    prior = set()
    for level, days in LEVELS.items():
        keys, counts = select(frames, held_out, days)
        if not prior < set(keys) or not counts["events"] or held_out.intersection(keys):
            raise ValueError("Invalid B4 selection")
        prior = set(keys)
        payload = encoded(keys)
        frozen(folder / f"B4-{level}-keys.json", payload)
        plan["levels"][level] = dict(days=days, rows=counts, keys_sha256=sha256(payload).hexdigest())
    frozen(report, (json.dumps(plan, indent=2) + "\n").encode())
    return plan


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--folder", type=Path, default=Path("data_artifacts/phase77"))
    parser.add_argument("--report", type=Path, default=Path("docs/phase7/phase77/profile_history.json"))
    args = parser.parse_args()
    print(json.dumps(generate(args.folder, args.report), indent=2))
