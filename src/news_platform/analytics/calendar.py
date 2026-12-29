"""Date-only fields stay civil dates. Absolute cutoffs are UTC and end-exclusive."""

from datetime import date, datetime, time, timedelta, timezone as tz
from zoneinfo import ZoneInfo

import polars as pl

from news_platform.analytics.time_kpi import PUBLISHED, METRICS, totals, series

DASHBOARD_TZ = "Asia/Ho_Chi_Minh"
MODES = ("complete", "elapsed")


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError("Timezone-aware timestamp required")
    return value.astimezone(tz.utc)


def normalized(frame):
    """Normalize all typed instant columns (crawl, publication, processing or update)."""
    columns = []
    for key, dtype in frame.schema.items():
        if isinstance(dtype, pl.Datetime):
            if not dtype.time_zone:
                raise ValueError(f"Missing timezone for {key}")
            columns.append(pl.col(key).dt.convert_time_zone("UTC"))
    return frame.with_columns(columns)


def visible(events, watermark):
    if events["event_id"].null_count() or events["event_id"].n_unique() != events.height:
        raise ValueError("Expected canonical unique event_id")
    data = normalized(events)
    if data.schema["first_published_at"] == pl.Null:
        data = data.with_columns(pl.col("first_published_at").cast(pl.Datetime(time_zone="UTC")))
    return data.filter(pl.col("first_published_at") < utc(watermark)).with_columns(
        *[pl.when(pl.col(c) >= 0).then(pl.col(c)).otherwise(None).alias(c) for c in METRICS]
    )


def time_series(events, watermark=PUBLISHED, timezone=DASHBOARD_TZ):
    frame = visible(events, watermark).with_columns(
        pl.col("first_published_at").dt.convert_time_zone(timezone).dt.date().alias("reported"),
        pl.col("incident_date")
        .cast(pl.String)
        .str.to_date("%Y-%m-%d", strict=False)
        .alias("occurred"),
    )
    return series(frame)


def _start(d: date, grain):
    if grain == "week":
        return d - timedelta(days=d.weekday())
    if grain == "month":
        return d.replace(day=1)
    if grain == "day":
        return d
    raise ValueError(grain)


def periods(watermark, grain, mode, timezone=DASHBOARD_TZ):
    """Pair whole calendar periods or equal UTC durations, capped by the shorter period."""
    zone = ZoneInfo(timezone)
    end = utc(watermark)
    boundary = _start(end.astimezone(zone).date(), grain)
    prior = _start(boundary - timedelta(days=1), grain)

    def midnight(day):
        return utc(datetime.combine(day, time.min, zone))

    current, previous = midnight(boundary), midnight(prior)
    if mode == "complete":
        earlier = _start(prior - timedelta(days=1), grain)
        return (previous, current), (midnight(earlier), previous)
    if mode == "elapsed":
        length = min(end - current, current - previous)
        return (current, current + length), (previous, previous + length)
    raise ValueError(mode)


def compare(events, watermark=PUBLISHED, timezone=DASHBOARD_TZ, modes=MODES):
    mark = utc(watermark)
    frame = visible(events, mark)
    out = []

    def period_row(start, end):
        part = frame.filter(pl.col("first_published_at").is_between(start, end, closed="left"))
        result = totals(part)
        result.update(
            start=start.isoformat(),
            end=end.isoformat(),
            observed_days=part["first_published_at"]
            .dt.convert_time_zone(timezone)
            .dt.date()
            .n_unique(),
        )
        return result

    for mode in modes:
        for grain in ("day", "week", "month"):
            now, prev = (period_row(*r) for r in periods(mark, grain, mode, timezone))
            for key in ("events", *METRICS):
                a, b = now[key], prev[key]
                gap = a - b if a is not None and b is not None else None
                row = dict(
                    grain=grain,
                    mode=mode,
                    metric=key,
                    timezone=timezone,
                    watermark=mark.isoformat(),
                    is_complete=mode == "complete",
                    current=a,
                    previous=b,
                    delta=gap,
                    delta_pct=100 * gap / b if gap is not None and b else None,
                )
                for label, period in (("current", now), ("previous", prev)):
                    for name in (
                        "start",
                        "end",
                        "observed_days",
                        "known_any",
                        "coverage_any",
                        "total_fatalities_coverage",
                        "total_injuries_coverage",
                    ):
                        row[f"{label}_{name}"] = period[name]
                out.append(row)
    return out
