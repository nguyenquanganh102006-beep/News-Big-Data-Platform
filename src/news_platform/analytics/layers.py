"""Missing field metrics by Medallion layer."""

import polars as pl


LOCATION = "province district ward city region road".split()


def missing(frame, level, keys):
    event = level == "Gold"
    loc = LOCATION + ["location_full" if event else "location_text"]
    vehicle = (
        pl.col("vehicles_involved").str.json_decode(pl.List(pl.String))
        if event
        else pl.col("vehicles")
    )
    flags = {
        "location": ~pl.any_horizontal(
            [pl.col(k).fill_null("").str.strip_chars() != "" for k in loc]
        ),
        "incident_date": pl.col("incident_date").fill_null("").str.strip_chars() == "",
        "vehicles": vehicle.list.len().fill_null(0) == 0,
        "fatalities": pl.col("total_fatalities" if event else "fatalities").is_null(),
        "injuries": pl.col("total_injuries" if event else "injuries").is_null(),
    }
    counts = [pl.len().alias("records")] + [expr.sum().alias(k) for k, expr in flags.items()]
    grouped = frame.group_by(keys).agg(counts).sort(keys) if keys else frame.select(counts)
    return (
        grouped.with_columns(
            [(pl.col(k) / pl.col("records")).alias(k + "_missing_rate") for k in flags]
        )
        .with_columns(pl.lit(level).alias("layer"), pl.lit(keys or "all").alias("dimension"))
        .to_dicts()
    )
