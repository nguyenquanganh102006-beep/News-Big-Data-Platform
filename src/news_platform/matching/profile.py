"""Evidence extracted from a report; missing facts remain unknown.

These rules describe the incident, not its publisher. They never consult URL,
source, event labels, or a gazetteer mapping places to guessed provinces.
"""

from datetime import date, timedelta, timezone
from functools import lru_cache
import html
import re
import unicodedata

from bs4 import BeautifulSoup


VN_TIME = timezone(timedelta(hours=7))
PROFILE_VERSION = "incident-profile-v3-independent-discriminators"
NAME = r"[A-ZÀ-ỸĐ][\wÀ-ỹĐđ]*(?:[-–][\wÀ-ỹĐđ]+)?"
PLACE_NAME = rf"{NAME}(?:\s+(?:{NAME}|\d+|[-–—])){{0,8}}"
PLACE_PATTERNS = {
    "road": rf"(?i:\bđường|\bđại lộ|\bquốc lộ|\bcao tốc)\s+({PLACE_NAME}|\d+[A-Z]?)",
    "tunnel": rf"(?i:\bhầm chui|\bhầm)\s+({PLACE_NAME})",
    "bridge": rf"(?i:\bcầu)\s+({PLACE_NAME})",
    "ward": rf"(?i:\bphường|\bxã|\bthị trấn)\s+({PLACE_NAME}|\d+)",
    "district": r"\b([A-Z][a-z]+(?:\s+[A-Z][a-z]+){0,2})\s+(?i:district)\b",
}
ROLE_PATTERNS = {
    "pedestrian": r"đi bộ|băng qua (?:đường|cao tốc)",
    "pregnant_woman": r"thai phụ|(?:phụ nữ|người phụ nữ|nạn nhân|chị[^,.]{0,15}) (?:mang bầu|mang thai)",
    "student": r"nữ sinh|nam sinh|học sinh",
    "learner_driver": r"học viên|tập lái",
}
SCENE_PATTERNS = {
    "coastal_road": r"đường ven biển",
    "underpass": r"hầm chui",
    "rail_crossing": r"lối đi tự mở|đường ngang|đường sắt",
}


@lru_cache(maxsize=8192)
def clean(value):
    return " ".join(
        unicodedata.normalize(
            "NFC",
            BeautifulSoup(html.unescape(value or ""), "html.parser").get_text(" ", strip=True),
        ).split()
    )


def token(value):
    return " ".join(unicodedata.normalize("NFC", value or "").casefold().split())


def road_token(value):
    value = token(value)
    value = re.sub(r"\s*[-–—]\s*", "-", value)
    value = re.sub(
        r"^(?:đường tỉnh|quốc lộ|tỉnh lộ|cao tốc|đại lộ|xa lộ|đường|ql|tl|đt)\s*", "", value
    )
    value = re.sub(r"^(?:interstate|i)[ -]*(\d+[a-z]?)$", r"interstate:\1", value)
    return re.sub(r"^(us|sh|sr|nh)[ -]*(\d+[a-z]?)$", r"\1:\2", value)


@lru_cache(maxsize=8192)
def text_profile(text, published_iso):
    places = {}
    for kind, pattern in PLACE_PATTERNS.items():
        found = set()
        for match in re.finditer(pattern, text):
            prefix = text[: match.start()]
            # 'quận Cầu Giấy' is an administrative name, not 'cầu Giấy'.
            if re.search(r"(?:quận|huyện|phường|xã|thị trấn)\s*$", prefix, re.I):
                continue
            context = re.split(r"[.!?;]|va chạm|xảy ra|hiện trường", prefix, flags=re.I)[-1]
            if re.search(r"(?:quê|trú|bệnh viện|điều trị|cấp cứu)[^.!?;]*$", context, re.I):
                continue
            if re.search(r"\b(?:UBND|HĐND|công an|bí thư|chủ tịch)\s*$", prefix, re.I):
                continue
            parts = []
            for part in match.group(1).split():
                if part in ("-", "–", "—") and parts:
                    parts.append("-")
                elif part[0].isupper() or part[0].isdigit():
                    parts.append(part)
                else:
                    break
            while parts and parts[-1] == "-":
                parts.pop()
            if parts:
                found.add(token(" ".join(parts)))
        places[kind] = sorted(found)
    lowered = token(text)
    roles = sorted(name for name, pattern in ROLE_PATTERNS.items() if re.search(pattern, lowered))
    scenes = sorted(name for name, pattern in SCENE_PATTERNS.items() if re.search(pattern, lowered))
    # A plate or vehicle model is stronger than a generic vehicle class.
    identifiers = sorted(
        set(re.findall(r"\b\d{2}[A-Z]\d?[- ](?:\d{3}\.\d{2}|\d{4,5})(?![\w.])", text))
    )
    for match in re.finditer(
        r"(?i:registration(?:\s+number)?|licen[cs]e\s+plate|number\s+plate)\s*[:#]?\s*([A-Z0-9]{2,8}[- ][A-Z0-9]{3,6})(?![\w.])",
        text,
    ):
        value = match.group(1)
        if not re.search(r"X{2,}|\*", value) and sum(c.isdigit() for c in value) >= 4:
            identifiers.append(value)
    dates = set()
    if published_iso:
        from datetime import datetime

        reference = datetime.fromisoformat(published_iso).astimezone(VN_TIME).date()
        for match in re.finditer(
            r"(?:\bngày|\bsáng|\btrưa|\bchiều|\btối|\bđêm|\brạng sáng)\s+"
            r"(\d{1,2})[/-](\d{1,2})(?:[/-](\d{4}))?",
            lowered,
        ):
            day, month, year = match.groups()
            possibilities = []
            for y in (
                [int(year)] if year else [reference.year - 1, reference.year, reference.year + 1]
            ):
                try:
                    candidate = date(y, int(month), int(day))
                except ValueError:
                    continue
                if candidate <= reference + timedelta(days=1):
                    possibilities.append(candidate)
            if possibilities:
                dates.add(min(possibilities, key=lambda d: abs((d - reference).days)).isoformat())
    specific = bool(
        re.search(r"va chạm|tông|đâm|(?:vụ|sau) tai nạn|tai nạn (?:giao thông )?liên hoàn", lowered)
    )
    return {
        "places": places,
        "roles": roles,
        "scenes": scenes,
        "identifiers": [token(v).replace(" ", "") for v in identifiers],
        "incident_dates": sorted(dates),
        "specific_incident": specific,
    }


def incident_profile(article):
    text = clean(
        article.get("text") or f"{article.get('title', '')}. {article.get('description', '')}"
    )
    stamp = article.get("published_at")
    base = text_profile(text, stamp.isoformat() if stamp else "")
    # Copy cached data: per-article structured fields must never mutate the
    # profile of another article with the same text.
    result = {**base, "places": {k: list(v) for k, v in base["places"].items()}}
    from .location import location_fields

    fields = location_fields(article)
    if fields["language"] == "en":
        result["incident_dates"] = []
        result["specific_incident"] = bool(
            re.search(
                r"\bcrash|\bcollision|\bcollided|\bstruck|\bhit-and-run|\boverturned|\b(?:road|traffic|vehicle)\s+accident",
                text,
                re.I,
            )
        )
    if fields["incident_date"]:
        try:
            result["incident_dates"] = [date.fromisoformat(fields["incident_date"]).isoformat()]
        except ValueError:
            pass
    flags = article.get("flags") or []
    if not fields["incident_date"] and any(
        flag in flags
        for flag in (
            "missing_incident_date",
            "conflicting_incident_date",
            "reporting_date_not_used_as_incident_date",
        )
    ):
        result["incident_dates"] = []
    if fields["road"]:
        result["places"]["road"] = sorted(
            set(road_token(v) for v in fields["road"].split(" / ") if v.strip())
        )
    else:
        result["places"]["road"] = sorted(set(road_token(v) for v in result["places"]["road"]))
    if article.get("ward"):
        result["places"]["ward"] = sorted(set(result["places"]["ward"] + [token(article["ward"])]))
    return result


def compare_profiles(left, right):
    a, b = incident_profile(left), incident_profile(right)
    conflicts, shared_places = [], []
    from .location import location_fields, compatible_location, country_token
    from .identity_evidence import clock_minutes, kilometre_markers

    left_location, right_location = location_fields(left), location_fields(right)
    for field in ("country", "region", "city"):
        x, y = token(left_location[field]), token(right_location[field])
        if field == "country":
            x, y = country_token(x), country_token(y)
        if x and y and x != y:
            conflicts.append("conflicting_" + field)
    for field in ("province", "district", "ward"):
        x, y = token(left.get(field)), token(right.get(field))
        if x and y and x != y:
            conflicts.append(f"conflicting_{field}")
    for kind in PLACE_PATTERNS:
        x, y = set(a["places"][kind]), set(b["places"][kind])
        if x & y:
            shared_places.extend(f"{kind}:{place}" for place in sorted(x & y))
        # Multiple mentions may be route endpoints or background incidents.
        # A single incompatible named scene on each side is a reliable veto.
        elif len(x) == len(y) == 1:
            conflicts.append(f"conflicting_{kind}")
    x, y = set(a["incident_dates"]), set(b["incident_dates"])
    if len(x) == len(y) == 1 and not x & y:
        conflicts.append("conflicting_incident_date")
    roles = sorted(set(a["roles"]) & set(b["roles"]))
    scenes = sorted(set(a["scenes"]) & set(b["scenes"]))
    identifiers = sorted(set(a["identifiers"]) & set(b["identifiers"]))
    same_province = compatible_location(left, right)
    delta = abs((left["published_at"] - right["published_at"]).total_seconds()) / 3600
    same_day = (
        left["published_at"].astimezone(VN_TIME).date()
        == right["published_at"].astimezone(VN_TIME).date()
        if left.get("province") and right.get("province")
        else False
    )
    dates_agree = bool(x & y)
    vehicles = bool(set(left.get("vehicles", [])) & set(right.get("vehicles", [])))
    # Require corroboration from a different family of attributes. Same topic,
    # province, date and generic vehicle class alone do not identify an event.
    specific_places = [
        place for place in shared_places if place.startswith(("road:", "bridge:", "tunnel:"))
    ]
    left_payload = left.get("incident_time_text")
    right_payload = right.get("incident_time_text")
    first, second = clock_minutes(left_payload), clock_minutes(right_payload)
    if dates_agree and first is not None and second is not None:
        difference = abs(first - second)
        if difference > 90:
            conflicts.append("conflicting_incident_clock")
    markers_left = kilometre_markers(
        clean(left.get("title", "") + " " + left.get("description", ""))
    )
    markers_right = kilometre_markers(
        clean(right.get("title", "") + " " + right.get("description", ""))
    )
    if (
        specific_places
        and len(markers_left) == len(markers_right) == 1
        and abs(next(iter(markers_left)) - next(iter(markers_right))) > 2
    ):
        conflicts.append("conflicting_road_segment")
    shared_markers = sorted(
        kilometre_markers(left.get("text") or "") & kilometre_markers(right.get("text") or "")
    )
    named_identity = bool(specific_places and vehicles and (dates_agree or same_day))
    identifier_identity = bool(
        identifiers and (roles or shared_places) and same_province and delta <= 24
    )
    # Generic roles (student/pedestrian) and scene classes (rail crossing)
    # describe many incidents in one province; they are not identity proof.
    strength = 1.0 if named_identity or identifier_identity else None
    return {
        "conflicts": sorted(set(conflicts)),
        "shared_places": shared_places,
        "shared_road_markers": shared_markers,
        "shared_roles": roles,
        "shared_scenes": scenes,
        "shared_identifiers": identifiers,
        "same_incident_date": dates_agree,
        "same_publication_day": same_day,
        "identity": strength,
        "delta_hours": delta,
        "left_profile": a,
        "right_profile": b,
    }
