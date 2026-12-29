"""Offline, evidence-scoped GeoNames lookup. Publishers are never location evidence.

Names identify candidate sets, never the largest city with that name. Country
and administrative evidence narrow those sets; unresolved homonyms stay null.
GeoNames data: https://www.geonames.org/ (CC BY 4.0).
"""

from collections import defaultdict
from functools import lru_cache
import json
from pathlib import Path
import re
import unicodedata

VERSION = "geonames-country-v2-reviewed-local-places"
TOKEN = re.compile(r"[^\W_]+(?:['’-][^\W_]+)*", re.UNICODE)
STOP = set(
    (
        "a an the man woman child driver crash accident collision car bus truck van bike road "
        "street highway police people fatal dead injured one two three four five six seven "
        "eight nine ten may march april june july august september october november december "
        "monday tuesday wednesday thursday friday saturday sunday north south east west "
        "central new old union home hospital university school fire rescue toyota honda ford "
        "tesla mazda nissan hyundai side"
    ).split()
)
DIRECTIONS = {
    "northwest",
    "northeast",
    "southwest",
    "southeast",
    "northern",
    "southern",
    "eastern",
    "western",
    "southernregion",
    "centralregion",
}
NON_SCENE = re.compile(
    r"\b(?:from|born in|native of|resident of|residents of|lives? in|based in|"
    r"treated (?:at|in)|hospital(?:ized)? (?:at|in)|taken to|transported to|"
    r"flown to|airlifted to|wedding in|returning from|travelling from|heading from|bound for|"
    r"work(?:s|ed|ing)? (?:in|at)|employed (?:in|at)|stud(?:y|ies|ied) in|studying in)\b[^.;:]{0,65}$",
    re.I,
)
ROAD_SUFFIX = re.compile(
    r"^\s+(?:Road|Street|Lane|Avenue|Drive|Highway|Boulevard|Way|Bridge|"
    r"Freeway|Expressway|Parkway|Pass|Trail|Crossing|Marker|"
    r"County|District|Township|School|Hospital|University)\b",
    re.I,
)
LOCATIVE = re.compile(
    r"\b(?:in|near|at|outside|around|within|between|through|north of|south of|east of|west of)\s+"
    r"(?:(?:northwest|northeast|southwest|southeast|north|south|east|west|central|downtown|uptown)\s+)?"
    r"(?:(?:the city|the town|city|town|village) of\s+)?$",
    re.I,
)
INCIDENT = re.compile(
    r"\b(?:crash\w*|collisions?|collid(?:e[ds]?|ing)|accidents?|hit-and-run|struck|overturn\w*|"
    r"rollover|hit|rammed|rams|ramming|plung\w*|wreck\w*)\b",
    re.I,
)
ALIASES = {
    "usa": "US",
    "u.s.": "US",
    "u.s.a.": "US",
    "uk": "GB",
    "u.k.": "GB",
    "england": "GB",
    "scotland": "GB",
    "wales": "GB",
    "northern ireland": "GB",
    "viet nam": "VN",
    "vietnam": "VN",
}
# Common abbreviated regional name; "Jersey" alone does not identify the
# Channel Island rather than New Jersey. Additional article context is needed.
COUNTRY_HOMONYMS = {"jersey": {"JE", "US"}}
CA_CODES = dict(
    zip(
        "AB BC MB NB NL NS NT NU ON PE QC SK YT".split(),
        "01 02 03 04 05 07 13 14 08 09 10 11 12".split(),
    )
)
AU_CODES = {
    "NSW": "02",
    "QLD": "04",
    "VIC": "07",
    "TAS": "06",
    "ACT": "01",
    "NT": "03",
    "SA": "05",
    "WA": "08",
}


def norm(value):
    return " ".join(
        "".join(c for c in unicodedata.normalize("NFKD", value) if not unicodedata.combining(c))
        .casefold()
        .split()
    )


@lru_cache(maxsize=1)
def gazetteer():
    import geonamescache

    gc = geonamescache.GeonamesCache(min_city_population=1000)
    countries = gc.get_countries()
    names = defaultdict(list)
    regions = defaultdict(set)
    admin = {}
    all_cities = gc.get_cities()
    for city in all_cities.values():
        name = norm(city["name"])
        if len(name) < 3 or name in STOP or re.sub(r"\W", "", name) in DIRECTIONS:
            continue
        names[name].append(
            (city["geonameid"], city["name"], city["countrycode"], city["admin1code"])
        )
    # Alternative names add ambiguity candidates for primary names, rather than
    # treating every multilingual/short alias as a new matchable city.
    for city in all_cities.values():
        value = (city["geonameid"], city["name"], city["countrycode"], city["admin1code"])
        for alias in city["alternatenames"]:
            key = norm(alias)
            if key in names and value not in names[key]:
                names[key].append(value)
    metadata = json.loads(
        (Path(__file__).parents[1] / "config/geonames_admin1.json").read_text(encoding="utf-8")
    )
    for code, name, ascii_name, _ in metadata["rows"]:
        country, region = code.split(".", 1)
        admin.setdefault((country, region), name)
        for alias in (name, ascii_name):
            if (
                len(alias) >= 4
                and norm(alias) not in STOP
                and re.sub(r"\W", "", norm(alias)) not in DIRECTIONS
            ):
                regions[norm(alias)].add((country, region))
    country_names = {norm(v["name"]): k for k, v in countries.items()}
    country_names.update(ALIASES)
    codes = defaultdict(set)
    for code in gc.get_us_states():
        codes[code].add(("US", code))
    for code, value in CA_CODES.items():
        codes[code].add(("CA", value))
    for code, value in AU_CODES.items():
        codes[code].add(("AU", value))
    supplement = json.loads(
        (Path(__file__).parents[1] / "config/geonames_supplement.json").read_text(encoding="utf-8")
    )
    for key, identity, name, country, region in supplement["places"]:
        if key in STOP or len(key) < 3 or re.sub(r"\W", "", key) in DIRECTIONS:
            continue
        value = (identity, name, country, region)
        if value not in names[key]:
            names[key].append(value)
    counties = defaultdict(set)
    suffixes = {
        "US": ("County", "Parish", "Borough"),
        "CA": ("County", "District"),
        "GB": ("County", "District", "Borough"),
        "IN": ("District",),
        "IE": ("County",),
        "NZ": ("District",),
        "ZA": ("District",),
    }
    for code, name, ascii_name, _ in supplement["admin2"]:
        country, region, *_ = code.split(".")
        for raw in (name, ascii_name):
            base = re.sub(r"^(?:County|District|Parish|Borough)(?: of)?\s+", "", raw, flags=re.I)
            base = re.sub(r"\s+(?:County|District|Parish|Borough)$", "", base, flags=re.I)
            if len(base) < 3:
                continue
            for suffix in suffixes.get(country, ()):
                counties[norm(base + " " + suffix)].add((country, region))
            if "-" in base:
                counties[norm(base)].add((country, region))
    return names, regions, admin, countries, country_names, codes, counties


def mentions(text, index):
    """Longest primary-name matches, with offsets for scene-context checks."""
    tokens = list(TOKEN.finditer(text))
    found = []
    for size in range(6, 0, -1):
        for start in range(len(tokens) - size + 1):
            a, b = tokens[start].start(), tokens[start + size - 1].end()
            raw = text[a:b]
            if raw.endswith(("'s", "’s")):
                b -= 2
                raw = raw[:-2]
            if any(x <= a and b <= y for x, y, _, _ in found):
                continue
            key = norm(raw)
            if key not in index or not raw[0].isupper():
                continue
            if ROAD_SUFFIX.search(text[b:]) or NON_SCENE.search(text[max(0, a - 100) : a]):
                continue
            following = re.match(r"\s+([A-Z][\w-]*)", text[b:])
            if following and following.group(1) not in {
                "Crash",
                "Collision",
                "Accident",
                "RCMP",
                "Police",
                "Highway",
                "State",
                "Province",
                "Head-On",
                "Fatal",
                "Deadly",
                "Hit-and-Run",
                "Rollover",
                "Car",
                "Bus",
                "Truck",
                "Motorcycle",
                "Pedestrian",
                "Sheriff",
                "Coroner",
                "Monday",
                "Tuesday",
                "Wednesday",
                "Thursday",
                "Friday",
                "Saturday",
                "Sunday",
            }:
                continue
            if re.match(
                r"\s+(?:de|del|of|at)\b[^.;]{0,55}\b(?:restaurant|hotel|school|hospital|mall)\b",
                text[b:],
                re.I,
            ):
                continue
            if re.match(r"\s+(?:de|del|de los|de las|of the)\s+[A-Z]", text[b:]):
                continue
            found.append((a, b, raw, index[key]))
    return sorted(found)


def scene_city(a, b, sentence, field, raw, result):
    prefix = sentence[:a]
    suffix = sentence[b:]
    if NON_SCENE.search(prefix[-100:]):
        return False
    if LOCATIVE.search(prefix):
        return True
    if re.search(r"\b(?:in|near|on|at)\s+[^.;:]+['’]s\s*$", prefix):
        return True
    if re.match(r"['’]s\s+", suffix) and re.search(r"\bon\s*$", prefix, re.I):
        return True
    if field in ("title", "description") and re.match(
        r"\s+(?:police|RCMP|fire department)\b", suffix, re.I
    ):
        return True
    # Dateline/title scene modifiers, not "Auburn teen" (victim origin).
    if field == "title" and not prefix.strip(" []("):
        if re.match(r"\s*[,:(—–-]", suffix):
            return True
        if re.match(
            r"\s+(?:(?:head-on|fatal|deadly|rollover|car|bus|truck|motorcycle|pedestrian)\s+)?(?:crash|collision|accident|hit-and-run|RCMP)\b",
            suffix,
            re.I,
        ):
            return True
    return False


def infer_geography(units, result):
    """Fill missing country only, retaining unambiguous city/admin identity."""
    if result.country is not None:
        return
    names, regions, admin, countries, country_names, codes, counties = gazetteer()
    observations = []
    for field, sentence in units:
        if not INCIDENT.search(sentence):
            continue
        if re.search(
            r"\b(?:detour|diversion|alternate route|previous crash|separate incident|"
            r"(?:a|one|two|\d+) (?:days?|weeks?|months?|years?) ago|last year|related story)\b",
            sentence,
            re.I,
        ):
            continue
        cities = [
            m
            for m in mentions(sentence, names)
            if scene_city(m[0], m[1], sentence, field, m[2], result)
        ]
        # A city named Ontario/Alabama must not compete with the administrative
        # suffix in "London, Ontario" / "Birmingham, Alabama".
        cities = [
            m
            for m in cities
            if not (
                (norm(m[2]) in regions or norm(m[2]) in country_names)
                and any(
                    previous[1] < m[0] and re.fullmatch(r"\s*,\s*", sentence[previous[1] : m[0]])
                    for previous in cities
                )
            )
        ]
        cities = [
            m
            for m in cities
            if norm(m[2]) not in country_names
            or re.search(r"\bcity of\s*$", sentence[: m[0]], re.I)
        ]
        region_mentions = mentions(sentence, regions)
        # Regions must be locative, a dateline, a city suffix, or the agency
        # reporting this incident. A bare mention elsewhere is insufficient.
        selected = []
        for a, b, raw, pairs in region_mentions:
            prefix = sentence[:a]
            suffix = sentence[b:]
            city_suffix = any(
                cb <= a and re.fullmatch(r"\s*[,()]\s*", sentence[cb:a]) for _, cb, _, _ in cities
            )
            # "Ontario" can also be a US city; "Georgia" is a country.
            # Do not let a region lookup silently erase those alternatives.
            alternate_countries = {v[2] for v in names.get(norm(raw), [])}
            if norm(raw) in country_names:
                alternate_countries.add(country_names[norm(raw)])
            if (
                alternate_countries - {code for code, _ in pairs}
                and not city_suffix
                and not re.search(r"\b(?:state|province) of\s*$", prefix, re.I)
                and not re.match(r"\s+(?:State|Province)\b", suffix, re.I)
            ):
                continue
            dateline = (
                field == "title" and not prefix.strip(" [(") and re.match(r"\s*[,:(—–-]", suffix)
            )
            title_modifier = field == "title" and re.match(
                r"\s+(?:crash|collision|accident)\b", suffix, re.I
            )
            if (
                LOCATIVE.search(prefix)
                or city_suffix
                or dateline
                or title_modifier
                or re.match(r"\s+(?:Highway Patrol|State Police|Police)\b", suffix, re.I)
            ):
                selected.append((raw, set(pairs)))
        for m in re.finditer(r"(?:,\s*|\(\s*)([A-Z]{2,3})(?=\s*\)|\s*[,—–-]|\s*$)", sentence):
            if m.group(1) in codes and (cities or field == "title"):
                selected.append((m.group(1), codes[m.group(1)]))
        county_mentions = mentions(sentence, counties)
        for a, b, raw, pairs in county_mentions:
            prefix = sentence[:a]
            suffix = sentence[b:]
            city_suffix = any(
                cb <= a and re.fullmatch(r"\s*,\s*", sentence[cb:a]) for _, cb, _, _ in cities
            )
            modifier = field == "title" and re.match(
                r"\s+(?:(?:freeway|road|highway|fatal|deadly|car|bus|truck)\s+)?(?:crash|collision|accident)\b",
                suffix,
                re.I,
            )
            if (
                LOCATIVE.search(prefix)
                or city_suffix
                or modifier
                or re.match(r"(?:['’]s)?\s+(?:Sheriff|Police|Coroner)", suffix, re.I)
                or (field == "title" and not prefix.strip(" [("))
            ):
                selected.append((raw, set(pairs)))
        # "Jammu" inside the administrative phrase "Jammu and Kashmir"
        # supplies no separate city identity.
        cities = [
            m
            for m in cities
            if not any(
                ra <= m[0]
                and m[1] <= rb
                and norm(raw) != norm(m[2])
                and any(norm(raw) == norm(label) for label, _ in selected)
                for ra, rb, raw, _ in region_mentions + county_mentions
            )
        ]
        explicit = set()
        for a, b, raw, code in mentions(sentence, country_names):
            if re.search(r"\b(?:north|south|east|west)\s*$", sentence[:a], re.I):
                continue
            administrative_parent = re.search(
                r"\b(?:governorate|province|state|region|district|county|capital) of\s*$",
                sentence[:a],
                re.I,
            )
            if (
                LOCATIVE.search(sentence[:a])
                or administrative_parent
                or any(
                    cb <= a and re.fullmatch(r"\s*[,()]\s*", sentence[cb:a])
                    for _, cb, _, _ in cities
                )
            ):
                explicit.add(code)
                explicit.update(c for c, _ in regions.get(norm(raw), set()))
                explicit.update(COUNTRY_HOMONYMS.get(norm(raw), set()))
        if cities or selected or explicit:
            observations.append(
                dict(
                    field=field,
                    sentence=sentence,
                    cities=cities,
                    regions=selected,
                    explicit=explicit,
                )
            )
    if not observations:
        return
    # Headline scene wins. Description/body can narrow the same city's aliases,
    # but unrelated later places cannot replace the headline scene.
    rank = {"title": 0, "description": 1, "content": 2}
    primary_rank = min(rank[o["field"]] for o in observations)
    primary = [o for o in observations if rank[o["field"]] == primary_rank]
    city_keys = {norm(m[2]) for o in primary for m in o["cities"]}
    support = primary + [
        o
        for o in observations
        if o not in primary and city_keys & {norm(m[2]) for m in o["cities"]}
    ]
    hints = [set(code for code, _ in pairs) for o in support for _, pairs in o["regions"]]
    hints += [o["explicit"] for o in support if o["explicit"]]
    region_sets = [set(pairs) for o in support for _, pairs in o["regions"]]
    choices = []
    weak = []

    def agency_city(observation, a, b):
        sentence = observation["sentence"]
        return bool(
            re.match(r"\s+(?:police|RCMP|fire department)\b", sentence[b:], re.I)
            and not LOCATIVE.search(sentence[:a])
        )

    has_scene_city = any(not agency_city(o, a, b) for o in support for a, b, _, _ in o["cities"])
    for observation in support:
        for a, b, raw, candidates in observation["cities"]:
            candidates = [
                v for v in candidates if all((v[2], v[3]) in pairs for pairs in region_sets)
            ]
            possible_city = {v[2] for v in candidates}
            # Unqualified "Ontario" may mean a province or a city, even if
            # every city in the cities subset happens to be in the US.
            if (
                not re.search(r"\bcity of\s*$", observation["sentence"][:a], re.I)
                and not region_sets
            ):
                possible_city.update(c for c, _ in regions.get(norm(raw), set()))
                if norm(raw) in country_names:
                    possible_city.add(country_names[norm(raw)])
            if has_scene_city and agency_city(observation, a, b):
                weak.append(possible_city)
            else:
                choices.append(possible_city)
    choices += hints
    if not choices:
        return
    scene_sources = [
        o for o in primary if any(not agency_city(o, a, b) for a, b, _, _ in o["cities"])
    ] or support
    result.evidence["city_country_candidates"] = [
        json.dumps(
            {
                "city": raw,
                "countries": sorted(
                    {
                        v[2]
                        for v in candidates
                        if all((v[2], v[3]) in pairs for pairs in region_sets)
                    }
                ),
            },
            ensure_ascii=False,
        )
        for o in scene_sources
        for a, b, raw, candidates in o["cities"]
        if not agency_city(o, a, b)
    ]
    possible = set.intersection(*choices)
    result.evidence["country_candidate_codes"] = sorted(possible)
    # A source prior must not flatten two explicitly nearby cities into an
    # unsupported distant-country reading. Cross-border pairs remain possible,
    # so this only requests review; it never selects a different country.
    geo_review = set()
    if len(possible) > 1:
        for o in scene_sources:
            city_mentions = sorted(o["cities"])
            for left, right in zip(city_mentions, city_mentions[1:]):
                if not re.fullmatch(
                    r"\s*,?\s*(?:near|outside)\s+", o["sentence"][left[1] : right[0]], re.I
                ):
                    continue
                for country in possible:
                    left_regions = {v[3] for v in left[3] if v[2] == country}
                    right_regions = {v[3] for v in right[3] if v[2] == country}
                    if left_regions and right_regions and not left_regions & right_regions:
                        geo_review.add(country)
    if geo_review:
        result.evidence["publisher_country_geo_review_codes"] = sorted(geo_review)
    if len(possible) != 1:
        result.review_reasons.append(
            "gazetteer_ambiguous_country" if possible else "gazetteer_conflicting_location"
        )
        return
    code = next(iter(possible))
    resolved = []
    if any(code not in candidates for candidates in weak):
        result.review_reasons.append("gazetteer_conflicting_location")
        return
    # A local road name may coincide with a distant town missing its road
    # suffix in RSS. A conflicting explicit Interstate designation vetoes
    # that inference; road syntax alone never assigns a country.
    primary_text = " ".join(s for f, s in units if f in ("title", "description"))
    if code != "US" and re.search(
        r"\b(?:I-\d{1,3}|Interstate\s+\d{1,3}|U\.S\.\s+(?:Highway|Route)\s+\d+)\b",
        primary_text,
        re.I,
    ):
        result.review_reasons.append("gazetteer_conflicting_location")
        return
    region_constraints = [
        {p for p in pairs if p[0] == code} for o in support for _, pairs in o["regions"]
    ]
    allowed = set.intersection(*region_constraints) if region_constraints else None
    scene_observations = [
        o for o in primary if any(not agency_city(o, a, b) for a, b, _, _ in o["cities"])
    ] or support
    for observation in scene_observations:
        for a, b, raw, candidates in observation["cities"]:
            if agency_city(observation, a, b):
                continue
            candidates = [
                v
                for v in candidates
                if v[2] == code and (allowed is None or (v[2], v[3]) in allowed)
            ]
            if not candidates:
                result.review_reasons.append("gazetteer_conflicting_location")
                return
            resolved.append((raw, candidates))
    proofs = [f"{VERSION} | {o['field']}: {o['sentence']}" for o in support]
    result.country = countries[code]["name"]
    result.country_method = "gazetteer_context"
    result.evidence["country"] = proofs
    old_region = regions.get(norm(result.region or ""), set())
    if old_region and not any(c == code for c, _ in old_region):
        result.region = None
        result.evidence.pop("region", None)
    if resolved:
        city_names = {norm(raw) for raw, _ in resolved}
        if len(city_names) == 1:
            result.city = resolved[0][0]
            result.evidence["city"] = proofs
        else:
            parents = {
                raw
                for observation in primary
                for a, b, raw, _ in observation["cities"]
                if re.match(r"['’]s\s+", observation["sentence"][b:])
            }
            if len(parents) == 1:
                result.city = next(iter(parents))
                result.evidence["city"] = proofs
        result.evidence["geonames_ids"] = [str(v[0]) for _, values in resolved for v in values]
    # Missing neighborhoods/towns in a population-limited gazetteer can share
    # a name with its only listed city. Only observed region evidence fills
    # the administrative field; city uniqueness alone never supplies a state.
    pairs = allowed or set()
    if pairs and resolved:
        pairs &= {(v[2], v[3]) for _, values in resolved for v in values}
    if result.region is None and len(pairs) == 1:
        pair = next(iter(pairs))
        result.region = admin.get(pair)
        if result.region:
            result.evidence["region"] = proofs
    if not result.location_text:
        result.location_text = ", ".join(
            v for v in (result.city, result.region, result.country) if v
        )
        result.evidence["location_text"] = proofs
