"""User-authorized country prior, recorded separately from article evidence."""

from functools import lru_cache
import json
from pathlib import Path


@lru_cache(maxsize=1)
def registry():
    return json.loads(
        (Path(__file__).parents[1] / "config/publisher_countries.json").read_text(encoding="utf-8")
    )["publishers"]


def publisher_info(source):
    if not isinstance(source, str):
        return None
    return registry().get(source.strip().lower().removeprefix("www."))


def apply_publisher_country(result, source):
    info = publisher_info(source)
    result.publisher_country = info.get("country") if info else None
    if result.country is not None:
        if result.country_method is None:
            result.country_method = "text_context"
        return result
    if not info or not info.get("country"):
        return result
    hard = {
        "multiple_events_in_article",
        "upstream_scope_excluded",
        "upstream_scope_uncertain",
        "source_content_conflict",
        "gazetteer_conflicting_location",
        "ambiguous_country",
    }
    if hard.intersection(result.review_reasons):
        return result
    from .geography import gazetteer, norm

    _, regions, _, countries, _, _, _ = gazetteer()
    code = next((key for key, value in countries.items() if value["name"] == info["country"]), None)
    choices = result.evidence.get("country_candidate_codes", [])
    if code is None or (choices and code not in choices):
        result.review_reasons.append("publisher_country_conflicts_with_text")
        return result
    if code in result.evidence.get("publisher_country_geo_review_codes", []):
        result.review_reasons.append("publisher_country_needs_geo_review")
        return result
    result.country = info["country"]
    result.country_method = "publisher_default"
    result.evidence["country"] = [
        f"publisher_default (assumed) | source={source} | country={result.country} | basis={info['basis']}"
    ]
    result.evidence["publisher_country_references"] = info.get("references", [])
    result.review_reasons = [
        flag
        for flag in result.review_reasons
        if flag not in ("missing_country", "gazetteer_ambiguous_country")
    ]
    result.review_reasons.append("country_assumed_from_publisher")
    candidates = [json.loads(v) for v in result.evidence.get("city_country_candidates", [])]
    cities = {v["city"] for v in candidates if code in v["countries"]}
    if result.city is None and len(cities) == 1:
        result.city = next(iter(cities))
        result.evidence["city"] = [
            f"Observed scene name; country disambiguated by publisher default: {result.city}"
        ]
    if result.region:
        pairs = regions.get(norm(result.region), set())
        if pairs and not any(country == code for country, _ in pairs):
            result.region = None
            result.evidence.pop("region", None)
    return result
