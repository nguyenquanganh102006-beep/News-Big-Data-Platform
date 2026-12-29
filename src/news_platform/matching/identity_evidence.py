"""Independent incident discriminators; no location or time-zone guessing."""

import re


def clock_minutes(value):
    """Parse one explicit local clock, not a publication timestamp."""
    if not value or not isinstance(value, str):
        return None
    match = re.search(
        r"(?<!\d)(\d{1,2})(?:\s*[:h]\s*(\d{1,2})?|\s+giờ(?:\s+(\d{1,2}))?)(?:\s*phút)?\s*([ap])\.?m\.?",
        value,
        re.I,
    )
    if not match:
        match = re.search(
            r"(?<!\d)(\d{1,2})(?:\s*[:h]\s*(\d{1,2})?|\s+giờ(?:\s+(\d{1,2}))?)(?:\s*phút)?(?:\s*([ap])\.?m\.?)?",
            value,
            re.I,
        )
    if not match:
        bare = re.search(r"(?<!\d)(\d{1,2})\s*([ap])\.?m\.?", value, re.I)
        if not bare or not 1 <= int(bare.group(1)) <= 12:
            return None
        return (int(bare.group(1)) % 12 + (12 if bare.group(2).casefold() == "p" else 0)) * 60
    hour = int(match.group(1))
    minute = int(match.group(2) or match.group(3) or 0)
    suffix = match.group(4)
    if minute >= 60 or hour > 23:
        return None
    if suffix:
        if not 1 <= hour <= 12:
            return None
        hour = hour % 12 + (12 if suffix.casefold() == "p" else 0)
    elif hour < 12 and not re.search(r"\bh\b|\d+h|giờ", value, re.I):
        # Bare English 5:30 could be morning or evening.
        return None
    return hour * 60 + minute


def kilometre_markers(text):
    values = []
    for match in re.finditer(r"\bkm\s*(\d{1,4})(?:\s*\+\s*(\d{1,3}))?\b", text, re.I):
        values.append(float(match.group(1)) + int(match.group(2) or 0) / 1000)
    for match in re.finditer(r"\b(?:milepost|mile\s+marker)\s*#?\s*(\d+(?:\.\d+)?)", text, re.I):
        values.append(float(match.group(1)) * 1.609344)
    return frozenset(values)
