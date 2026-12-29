"""Convert sim124 templates into independent, provenance-tagged canonical events."""

from datetime import datetime
import re
from uuid import uuid5

from news_platform.config import AGGREGATION_VERSION
from news_platform.matching.adapter import fingerprint, json_text
from news_platform.matching.aggregation import aggregate_members
from news_platform.matching.repository import EVENT_NAMESPACE
from news_platform.extraction.publisher_country import publisher_info
from scripts.simulation.sim_variants import MONTHS, PAIRS, PLACES, PROVINCES
from news_platform.preprocessing.utils import dedup_make_article_key

VI = re.compile(
    r"(.+): (.+) va chạm (.+) trên (quốc lộ \d+), (\d+) người tử vong, (\d+) người bị thương"
)
EN = re.compile(r"(\d+) killed, (\d+) injured in (\w+) and (\w+) crash on (Highway \d+) in (.+)")
VEHICLES = {(a, b): sorted([left.lower(), right]) for left, right, a, b in PAIRS}
VEHICLES.update({(left, right): sorted([left.lower(), right]) for left, right, _, _ in PAIRS})
VERSION = "sim124-template-v1"
CONFIG = fingerprint(VERSION)


def gold_rows(row):
    parent, n = row.get("simulation_parent_key"), row.get("simulation_variant")
    if not parent or type(n) is not int or not 1 <= n <= 9:
        raise ValueError("Missing simulation provenance")
    url = f"https://simulation.invalid/phase7-v1/{parent}/{n:02d}"
    key = dedup_make_article_key(row["source"], url)
    if row["link"] != url or row["article_key"] != key:
        raise ValueError("Invalid simulation identity")
    language = row["language"]
    match = {"vi": VI, "en": EN}[language].fullmatch(row["title"])
    if not match:
        raise ValueError("Unknown simulation template")
    stamp = row["pub_date"]
    day = datetime.fromisoformat(stamp)
    if language == "vi":
        province, left, right, road, deaths, injured = match.groups()
        country, region, city = "Vietnam", province, None
        clock = re.fullmatch(
            r"Vụ tai nạn xảy ra lúc (\d+) giờ (\d+) phút ngày "
            + day.strftime("%d/%m/%Y")
            + " tại "
            + re.escape(province)
            + r"\.",
            row["description"],
        )
        if province not in PROVINCES:
            raise ValueError("Unknown province")
    else:
        deaths, injured, left, right, road, place = match.groups()
        city, region = place.split(", ")
        province = None
        i = PLACES.index(place)
        country = "United States" if i < 16 else "Australia" if i < 19 else "Canada"
        clock = re.fullmatch(
            r"The collision occurred at (\d+):(\d+) on "
            + re.escape(f"{MONTHS[day.month - 1]} {day.day}, {day.year} in {place}, {country}."),
            row["description"],
        )
    if not clock:
        raise ValueError("Invalid simulation incident time")
    scene = day.replace(hour=int(clock[1]), minute=int(clock[2]))
    event_id = str(uuid5(EVENT_NAMESPACE, key))
    tag = dict(simulation_id="sim124", simulation_parent_key=parent, simulation_variant=n)
    geo = dict(
        country=country,
        region=region,
        province=province,
        city=city,
        district=None,
        ward=None,
        incident_date=scene.date().isoformat(),
        road=road,
        country_method="text_context",
    )
    vehicles = VEHICLES[left, right]
    member = dict(
        article_key=key,
        source=row["source"],
        url=url,
        title=row["title"],
        description=row["description"],
        published_at=stamp,
        language=language,
        publisher_country=(publisher_info(row["source"]) or {}).get("country"),
        vehicles=vehicles,
        fatalities=int(deaths),
        injuries=int(injured),
        flags=[],
        **geo,
    )
    agg = aggregate_members([member])
    payload = dict(
        row,
        **geo,
        accident_label="accident",
        vehicles=vehicles,
        fatalities=int(deaths),
        injuries=int(injured),
        review_reasons=[],
        incident_time_text=scene.strftime("%H:%M"),
    )
    article = dict(
        member,
        _id=key,
        vehicles=json_text(vehicles),
        flags="[]",
        field_timestamps=None,
        extraction_payload=json_text(payload),
        input_fingerprint=fingerprint(payload),
        ingested_at=stamp,
        **tag,
    )
    event = dict(
        _id=event_id,
        event_id=event_id,
        anchor_article_key=key,
        anchor_published_at=stamp,
        first_published_at=stamp,
        last_published_at=stamp,
        time_occurred=scene.isoformat(),
        location_full=agg["location_full"],
        vehicles_involved=article["vehicles"],
        total_fatalities=int(deaths),
        total_injuries=int(injured),
        article_count=1,
        aggregation_evidence=json_text(agg["evidence"]),
        review_reasons="[]",
        aggregation_version=AGGREGATION_VERSION,
        created_at=stamp,
        updated_at=stamp,
        languages=language,
        **geo,
        **tag,
    )
    link = dict(
        _id=key,
        article_key=key,
        event_id=event_id,
        decision="new_event",
        match_score=None,
        score_details=json_text(dict(decision="new_event", match_version=VERSION)),
        match_version=VERSION,
        config_fingerprint=CONFIG,
        model_fingerprint="none",
        assigned_at=stamp,
        **tag,
    )
    return dict(events=event, articles=article, links=link)
