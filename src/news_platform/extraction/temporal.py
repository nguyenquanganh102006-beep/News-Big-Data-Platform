"""Evidence-bound incident dates; publication date is only a reference year."""

from datetime import date, datetime, timedelta, timezone
import re

MONTHS = {
    name: i
    for i, names in enumerate(
        (
            ("january", "jan"),
            ("february", "feb"),
            ("march", "mar"),
            ("april", "apr"),
            ("may",),
            ("june", "jun"),
            ("july", "jul"),
            ("august", "aug"),
            ("september", "sep", "sept"),
            ("october", "oct"),
            ("november", "nov"),
            ("december", "dec"),
        ),
        1,
    )
    for name in names
}
MONTH = "|".join(sorted(MONTHS, key=len, reverse=True))
INCIDENT = (
    r"crash|colli|accident|overturn|struck|hit|tai nạn|va chạm|tông|lật|lao xuống|hiện trường"
)
REPORT = r"police\s+(?:said|reported|announced|identified|confirmed)|authorities\s+(?:said|reported|announced|identified|confirmed)|officials\s+(?:said|reported|announced|confirmed)|identified|announced|cho biết|xác nhận|thông tin|thông báo|khám nghiệm|đang điều tra"


def reference_date(published_at, language):
    try:
        value = published_at
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if isinstance(value, datetime):
            if language == "vi" and value.tzinfo:
                value = value.astimezone(timezone(timedelta(hours=7)))
            return value.date()
        if isinstance(value, date):
            return value
    except (ValueError, TypeError):
        pass
    return None


def extract_temporal(result, title, description, content, *, language, published_at=None):
    from news_platform.preprocessing.article_normalization import clean_text

    reference = reference_date(published_at, language)
    # Leading bracketed timestamps are often publication dates, not event dates.
    title = re.sub(r"^\s*\[[^\]]+\]\s*", "", clean_text(title))
    fields = [
        ("title", title),
        ("description", clean_text(description)),
        ("content", clean_text(content)),
    ]
    dates, times = {}, []
    for field, text in fields:
        for sentence in re.split(r"(?<=[!?;])\s+|(?<=\.)\s+(?=[A-ZÀ-Ỹ])|[\r\n]+", text):
            lowered = sentence.casefold()
            if re.search(
                r"last year|years ago|born|date of birth|năm ngoái|năm trước|sinh năm|đọc thêm|related stories",
                lowered,
            ):
                continue
            if not re.search(INCIDENT, lowered):
                continue
            found = []
            if language == "en":
                for m in re.finditer(
                    rf"\b({MONTH})\.?\s+(\d{{1,2}})(?:st|nd|rd|th)?(?:,?\s+(\d{{4}}))?\b",
                    sentence,
                    re.I,
                ):
                    found.append((m, m.group(3), MONTHS[m.group(1).lower()], int(m.group(2))))
                for m in re.finditer(
                    rf"\b(\d{{1,2}})(?:st|nd|rd|th)?\s+({MONTH})\.?(?:\s+(\d{{4}}))?\b",
                    sentence,
                    re.I,
                ):
                    found.append((m, m.group(3), MONTHS[m.group(2).lower()], int(m.group(1))))
            else:
                for m in re.finditer(
                    r"(?:ngày|sáng|trưa|chiều|tối|đêm|rạng sáng)\s+(\d{1,2})[/.\-](\d{1,2})(?:[/.\-](\d{4}))?",
                    sentence,
                    re.I,
                ):
                    found.append((m, m.group(3), int(m.group(2)), int(m.group(1))))
            for m in re.finditer(r"\b(20\d{2})-(\d{2})-(\d{2})\b", sentence):
                found.append((m, m.group(1), int(m.group(2)), int(m.group(3))))
            for match, year, month, day in found:
                # A parenthesized newsroom dateline cannot date the accident.
                if (
                    language == "en"
                    and re.search(r"\(\s*$", sentence[: match.start()])
                    and re.search(r"^\s*\)\s*[:\-–—]", sentence[match.end() :])
                ):
                    continue
                before, after = sentence[: match.start()], sentence[match.end() :]
                if (
                    language == "en"
                    and re.match(r"^\s*\([A-Za-z][\w. ]{1,40}\)", after)
                    and re.fullmatch(
                        r"[A-Z][\w'-]*(?:\s+[A-Z][\w'-]*)*(?:,\s*[A-Z][\w'-]*)?,\s*", before
                    )
                ):
                    result.review_reasons.append("reporting_date_not_used_as_incident_date")
                    continue
                if (
                    language == "en"
                    and re.search(
                        r"\b(?:released|published|issued|appealed|asked)\b[^.!?]{0,120}$",
                        before,
                        re.I,
                    )
                    and not re.search(
                        r"(?:occurred|happened|crashed|collided|took place)\s+(?:on\s+)?$",
                        before,
                        re.I,
                    )
                ):
                    result.review_reasons.append("reporting_date_not_used_as_incident_date")
                    continue
                past_incidents = list(re.finditer(INCIDENT, before, re.I))
                past_reports = list(re.finditer(REPORT, before, re.I))
                next_incident = re.search(INCIDENT, after, re.I)
                next_report = re.search(REPORT, after, re.I)
                reporting_date = (
                    past_reports
                    and (
                        not past_incidents or past_reports[-1].start() > past_incidents[-1].start()
                    )
                    or not past_incidents
                    and next_report
                    and (not next_incident or next_report.start() < next_incident.start())
                )
                if reporting_date:
                    result.review_reasons.append("reporting_date_not_used_as_incident_date")
                    continue
                if not year and not reference:
                    result.review_reasons.append("incident_date_year_missing")
                    continue
                years = [int(year)] if year else [reference.year, reference.year - 1]
                candidates = []
                for y in years:
                    try:
                        candidate = date(y, month, day)
                        if year or candidate <= reference:
                            candidates.append(candidate)
                    except ValueError:
                        continue
                if not candidates:
                    result.review_reasons.append("invalid_incident_date")
                    continue
                value = candidates[0].isoformat()
                if reference and candidates[0] > reference + timedelta(days=1):
                    result.review_reasons.append("incident_date_after_publication")
                    continue
                dates.setdefault(value, []).append(f"{field}: {sentence}")
                if not year:
                    result.review_reasons.append("incident_date_year_inferred")
            clock = (
                r"\b(?:at|around|about|before|after|shortly before|shortly after)\s+(?:\d{1,2}(?::\d{2})?\s*(?:a\.?m\.?|p\.?m\.?)|midnight|noon)\b"
                if language == "en"
                else r"(?:khoảng|lúc|vào hồi)\s+\d{1,2}\s*(?:giờ|h)(?:\s*\d{1,2}(?:\s*phút)?)?"
            )
            times.extend(f"{field}: {m.group()}" for m in re.finditer(clock, sentence, re.I))
    if len(dates) == 1:
        result.incident_date = next(iter(dates))
        result.evidence["incident_date"] = next(iter(dates.values()))
    elif dates:
        result.review_reasons.append("conflicting_incident_date")
        result.evidence["incident_date_candidates"] = [f"{k}: {v}" for k, v in dates.items()]
    if times:
        unique = list(dict.fromkeys(t.split(": ", 1)[1] for t in times))
        result.evidence["incident_time_text"] = list(dict.fromkeys(times))
        if len(unique) == 1:
            result.incident_time_text = unique[0]
        else:
            result.review_reasons.append("conflicting_incident_time")
    if result.incident_date is None:
        result.review_reasons.append("missing_incident_date")
    result.review_reasons = list(dict.fromkeys(result.review_reasons))
