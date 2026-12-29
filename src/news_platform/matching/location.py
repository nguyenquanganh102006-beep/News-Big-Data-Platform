"""Candidate blocking keys are separate from Vietnamese province names."""

import json
from functools import lru_cache
from .profile import token


@lru_cache(maxsize=8192)
def _payload(text):
    return json.loads(text)


def location_fields(article):
    payload = article.get("payload") or article.get("extraction_payload") or "{}"
    payload = _payload(payload) if isinstance(payload, str) else payload
    return {
        field: article.get(field) or payload.get(field)
        for field in (
            "country",
            "region",
            "city",
            "road",
            "incident_date",
            "incident_time_text",
            "language",
            "country_method",
            "publisher_country",
        )
    }


def location_key(article):
    keys = location_keys(article)
    return min(keys) if keys else None


def country_token(value):
    value = token(value)
    aliases = {
        "vn": "vietnam",
        "việt nam": "vietnam",
        "viet nam": "vietnam",
        "us": "united states",
        "usa": "united states",
        "u.s.": "united states",
        "u.s.a.": "united states",
        "uk": "united kingdom",
        "u.k.": "united kingdom",
        "england": "united kingdom",
        "scotland": "united kingdom",
        "wales": "united kingdom",
    }
    return aliases.get(value, value)


def location_keys(article):
    fields = location_fields(article)
    country = country_token(fields["country"])
    keys = set()
    if article.get("province") and country in ("", "vietnam"):
        keys.add("vn:" + token(article["province"]))
    elif country:
        keys.update(
            f"international:{country}:{field}:{token(fields[field])}"
            for field in ("region", "city")
            if token(fields[field])
        )
    # Registration + a named scene can identify an incident without guessing
    # its country. This is an identity block, never a geographical assignment.
    from .profile import incident_profile

    profile = incident_profile(article)
    scenes = {
        kind + ":" + name
        for kind in ("district", "ward", "road", "bridge", "tunnel")
        for name in profile["places"][kind]
        if len(name) >= 4 and not name.isdigit()
    }
    for identifier in profile["identifiers"]:
        keys.update("identity:" + identifier + ":" + scene for scene in scenes)
    return frozenset(keys)


def compatible_location(left, right):
    return bool(location_keys(left) & location_keys(right))
