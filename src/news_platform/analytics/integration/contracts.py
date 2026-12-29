"""Typed, transport-neutral GET contracts for the Streamlit preview."""

from dataclasses import dataclass
from datetime import date
from typing import Protocol
from zoneinfo import ZoneInfo

from news_platform.analytics.calendar import DASHBOARD_TZ

ROUTES = (
    "overview",
    "comparison",
    "time-series",
    "geography",
    "severity",
    "sources",
    "data-quality",
    "pipeline",
    "crawl",
)
PATHS = tuple("/analytics/" + k for k in ROUTES) + ("/events/search", "/events/{event_id}")


class Reader(Protocol):
    def pin(self): ...
    def read_table(self, name): ...
    def execute_query(self, qid, params): ...
    def get_watermark(self): ...


@dataclass(frozen=True)
class Request:
    start: str | None = None
    end: str | None = None
    timezone: str = DASHBOARD_TZ
    country: str | None = None
    province: str | None = None
    region: str | None = None
    city: str | None = None
    source: str | None = None
    language: str | None = None
    vehicle: str | None = None
    fatal_min: int | None = None
    injury_min: int | None = None
    casualty: str = "any"
    term: str | None = None
    fold: bool = False
    axis: str = "reported"
    grain: str = "month"
    mode: str = "elapsed"
    offset: int = 0
    limit: int = 50
    sort: str = "-first_published_at"

    def __post_init__(self):
        for value in (
            self.source,
            self.language,
            self.city,
            self.region,
            self.province,
            self.country,
            self.vehicle,
            self.term,
            self.start,
            self.end,
        ):
            if value is not None and not isinstance(value, str):
                raise ValueError("Expected scalar text filters")
        ZoneInfo(self.timezone)
        if self.start:
            date.fromisoformat(self.start)
        if self.end:
            date.fromisoformat(self.end)
        if self.start and self.end and self.start >= self.end:
            raise ValueError("Expected start < end")
        if self.grain not in ("day", "week", "month", "quarter", "year") or self.axis not in (
            "reported",
            "occurred",
        ):
            raise ValueError("Unknown calendar bucket")
        if self.mode not in ("elapsed", "complete"):
            raise ValueError("Unknown comparison mode")
        if self.casualty not in ("any", "missing", "positive", "confirmed_zero"):
            raise ValueError("Unknown casualty selection")
        if (
            type(self.limit) != int
            or type(self.offset) != int
            or not 1 <= self.limit <= 200
            or self.offset < 0
        ):
            raise ValueError("Invalid pagination")
        if self.sort not in (
            "event_id",
            "first_published_at",
            "-first_published_at",
            "-total_fatalities",
            "-total_injuries",
        ):
            raise ValueError("Invalid sort")
        for threshold in (self.fatal_min, self.injury_min):
            if threshold is not None and (type(threshold) != int or threshold < 0):
                raise ValueError("Invalid casualty threshold")
        if type(self.fold) != bool or (self.term is not None and len(self.term) > 256):
            raise ValueError("Invalid keyword parameters")
