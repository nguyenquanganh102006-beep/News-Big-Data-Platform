"""Fail closed on changed input bytes, broken references or different event populations."""
import json
from collections import Counter
from datetime import datetime
from hashlib import sha256

import polars as pl

from . import NAMES, VERSION, SIZES


def file_digest(path):
    h = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(512*1024), b""):
            h.update(chunk)
    return h.hexdigest()


def fingerprint(metadata):
    text = json.dumps({k:v for k,v in metadata.items() if k!="checksum"},
                      sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return sha256(text.encode("utf8")).hexdigest()


def population(frames):
    return {name:frames[name].height for name in NAMES}


def validate(frames):
    events, articles, links, reviews, extracted, catalog = (frames[name] for name in NAMES)
    for frame, key in [(events, "event_id")] + [(table, "article_key")
                     for table in (articles, links, reviews, extracted, catalog)]:
        if frame[key].null_count() or frame[key].n_unique()!=frame.height:
            raise ValueError(f"Invalid or duplicate {key}")
    keys = set(articles["article_key"])
    assigned = set(links["article_key"])
    pending = set(reviews["article_key"])
    if (assigned & pending or assigned | pending != keys
            or set(reviews["status"]) - {"pending"}):
        raise ValueError("Pending and assigned must partition Gold articles")
    eligible = catalog.filter(~pl.col("is_duplicate") & (pl.col("accident_label")=="accident"))
    if set(eligible["article_key"])!=keys or not keys.issubset(extracted["article_key"]):
        raise ValueError("Silver cohort and Gold keys disagree")
    for source in (eligible, extracted):
        cols = ["article_key", "source", "language"]
        joined = articles.select(cols).join(source.select(cols), on="article_key")
        if any(joined[c].ne_missing(joined[c+"_right"]).any() for c in cols[1:]):
            raise ValueError("Silver and Gold source or language mismatch")
    if Counter(links["event_id"])!=dict(events.select("event_id","article_count").iter_rows()):
        raise ValueError("Incorrect event count or orphaned member")
    anchors = links.filter(pl.col("decision")=="new_event")
    if (anchors.height!=events.height or
            set(anchors.select("event_id","article_key").iter_rows()) !=
            set(events.select("event_id","anchor_article_key").iter_rows())):
        raise ValueError("Anchor mismatch")
    stamps = links.join(articles.select("article_key","published_at"),on="article_key")
    bounds = stamps.group_by("event_id").agg(pl.col("published_at").min().alias("lo"),
                                             pl.col("published_at").max().alias("hi"))
    joined = events.join(bounds,on="event_id")
    if any(joined[k].ne_missing(joined[t]).any() for k,t in
           [("lo","first_published_at"),("hi","last_published_at")]):
        raise ValueError("Event publication bounds disagree with articles")
    for table in frames.values():
        for dtype in table.schema.values():
            if isinstance(dtype, pl.Datetime) and dtype.time_zone!="UTC":
                raise ValueError("Expected UTC-aware timestamp")
    return population(frames)


def read_verified(folder, metadata):
    size = metadata["size"]
    if (metadata != json.loads((folder/"manifest.json").read_bytes())
            or fingerprint(metadata)!=metadata["checksum"] or metadata["reference_version"]!=VERSION
            or metadata["synthetic"]!=(size!="S") or metadata["rows"]["events"]!=SIZES[size]
            or datetime.fromisoformat(metadata["watermark"]).utcoffset() is None):
        raise ValueError("Dataset identity mismatch")
    frames = {}
    for name in NAMES:
        path = folder/f"{name}.parquet"
        if file_digest(path)!=metadata["files"][name]["sha256"]:
            raise ValueError(f"Input bytes changed for {name}")
        frames[name] = pl.read_parquet(path, parallel="none")
    if validate(frames)!=metadata["rows"]:
        raise ValueError("Population mismatch")
    return frames
