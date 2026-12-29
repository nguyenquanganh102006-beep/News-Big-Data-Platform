"""Display and filtering helpers for Gold records."""

import json
import pandas as pd


def locality_label(row):
    """One first-level administrative area, separate from the country."""
    for field in ("province", "region"):
        value = row.get(field)
        if pd.notna(value) and str(value).strip() not in ("", "Chưa rõ"):
            return str(value).strip()
    return "Chưa rõ"


def area_label(row):
    return locality_label(row)


def review_category(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            pass
    if isinstance(value, str):
        value = [value]
    codes = value if isinstance(value, (list, tuple)) else []
    if "upstream_scope_excluded" in codes:
        return "outside_scope"
    if "upstream_scope_uncertain" in codes:
        return "uncertain_scope"
    return "matching"


def filter_articles(frame, sources=(), labels=(), query="", dates=None):
    result = frame.copy()
    if result.empty:
        return result
    if sources:
        result = result[result["source"].isin(sources)]
    if labels and "accident_label" in result:
        result = result[result["accident_label"].isin(labels)]
    if query.strip():
        text = result.get("title", pd.Series("", index=result.index)).fillna("").astype(str)
        if "description" in result:
            text = text + " " + result["description"].fillna("").astype(str)
        result = result[text.str.contains(query.strip(), case=False, regex=False)]
    if dates and len(dates) == 2 and "pub_date" in result:
        times = (
            pd.to_datetime(result["pub_date"], utc=True, errors="coerce")
            .dt.tz_convert("Asia/Ho_Chi_Minh")
            .dt.date
        )
        result = result[(times >= dates[0]) & (times <= dates[1])]
    return result
