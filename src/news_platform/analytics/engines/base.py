"""Metadata for revision-pinned snapshots."""

from dataclasses import dataclass


NAMES = ("events", "articles", "links", "reviews", "extracted", "catalog")


@dataclass
class Snapshot:
    key: str
    watermark: str
    schemas: dict
    revision: int = 0
