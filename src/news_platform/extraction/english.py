"""English road-incident text facts; publisher defaults are applied separately."""

from dataclasses import dataclass
import re

from news_platform.config import AccidentExtraction
from news_platform.preprocessing.article_normalization import clean_text
from .temporal import extract_temporal

VERSION = "english-evidence-v5.1-casualty-year-guard"
SMALL = dict(
    zip(
        "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen".split(),
        range(20),
    )
)
SMALL["both"] = 2
TENS = dict(
    zip("twenty thirty forty fifty sixty seventy eighty ninety".split(), range(20, 100, 10))
)
WORD = "|".join([*SMALL, *TENS, "hundred", "thousand"])
NUMBER = rf"(?:\d+(?:,\d{{3}})*|(?:{WORD})(?:[ -]+(?:{WORD}|and))*)"
UNIT = r"people|persons?|men|women|children|kids?|boys?|girls?|family members?|members? of (?:a |the )?family|of (?:a |the )?family|passengers?|drivers?|motorcyclists?|cyclists?|pedestrians?|victims?|teenagers?|teens?|students?|workers?|occupants?|others?|of them|brothers?|sisters?|tourists?|police officers?|Malayalis|Indians|Nepalis|Americans|Britons|Kenyans|Nigerians|Pakistanis|pilgrims|devotees|soldiers|policemen|cops|nationals?"
QUALIFIER = rf"(?:{UNIT}|were|was|are|is|has|had|been|have been|has been|reported|reportedly|seriously|critically|severely|serious|severe|critical|slightly|fatally|pronounced|left|found|confirmed|suffered|suffers|sustained|sustains|received|receives|life-threatening|life-changing|minor|major|moderate|elderly|young|male|female|adult|teenage|Nepalese)"
IMPACT = r"crash\w*|collisions?|collid(?:e[ds]?|ing)|overturn\w*|hit(?:s|ting)?|struck|rollover|rolled|plung\w*|rammed|rams|wreck\w*|mishap|accident|fire|flames|plow\w*|plough\w*|swerv\w*|flipped|veered"
NAME = r"[A-Z][\w&’'-]*(?:\s+(?:[A-Z][\w&’'-]*|\d+[A-Z]?)){0,5}"
ROAD_NAME = r"(?:[A-Z]\.?|[A-Z][\w’'-]*|\d+(?:st|nd|rd|th)?)(?:\s+(?:[A-Z]\.?|[A-Z][\w’'-]*|\d+(?:st|nd|rd|th)?)){0,6}"
VEHICLES = (
    ("ô tô", r"pickup(?:\s+truck)?|ute"),
    ("xe cứu thương", r"ambulance"),
    ("xe cứu hỏa", r"fire (?:engine|truck)"),
    (
        "xe đầu kéo",
        r"tractor[- ]trailer|semi[- ](?:truck|trailer)|articulated (?:lorry|truck)|18[- ]wheeler",
    ),
    ("xe máy điện", r"electric (?:motorcycle|motorbike|dirt bike)"),
    ("xe đạp điện", r"e[- ]bike|electric (?:bicycle|bike)"),
    ("xe máy", r"motorcycl\w*|motorbike|moped|motor scooter|dirt bike|boda[- ]boda|okada"),
    ("xe đạp", r"bicycle|bicyclist|cyclist"),
    ("xe hai bánh chưa rõ loại", r"bike|biker|two[- ]wheeler|scooter"),
    ("xe tải", r"truck|lorry|lorries|hgv|lgv|dumper"),
    ("xe khách", r"coach|minibus"),
    ("xe buýt", r"bus|buses|school bus"),
    ("taxi", r"taxi|cab"),
    ("xe ba bánh", r"rickshaw|tuk[- ]tuk|three[- ]wheeler"),
    ("máy cày", r"tractor"),
    ("tàu hỏa", r"train|locomotive"),
    ("ô tô", r"car|suv|sedan|pickup|ute|jeep|hatchback|coupe"),
    ("xe van", r"van|minivan"),
)
INCIDENTS = {
    "tong_duoi": r"rear[- ]end\w*",
    "lat_xe": r"overturn\w*|rollover|roll(?:s|ed)\b|flip(?:s|ped)",
    "va_cham": r"crash\w*|collisions?|collid(?:e[ds]?|ing)|head[- ]on|struck|hit[- ]and[- ]run|pile[- ]?up",
    "dam_vat_can": r"(?:hit|hits|struck|crash\w*|slam\w*)\s+(?:into\s+)?(?:a |the )?(?:tree|wall|pole|guardrail|barrier)",
    "roi_xuong": r"(?:plung\w*|fell|fall\w*|drove|driven)\s+(?:off|into|down)\s+(?:a |the )?(?:ravine|river|ditch|bay|canal|cliff)",
    "chay_xe": r"caught fire|burst into flames|engulfed in flames|vehicle fire|car fire",
    "mat_lai": r"lost control|loss of control",
}
# Explicit names are parsed first; the offline gazetteer fills missing countries.
US_STATES = "Alabama|Alaska|Arizona|Arkansas|California|Colorado|Connecticut|Delaware|Florida|Georgia|Hawaii|Idaho|Illinois|Indiana|Iowa|Kansas|Kentucky|Louisiana|Maine|Maryland|Massachusetts|Michigan|Minnesota|Mississippi|Missouri|Montana|Nebraska|Nevada|New Hampshire|New Jersey|New Mexico|New York|North Carolina|North Dakota|Ohio|Oklahoma|Oregon|Pennsylvania|Rhode Island|South Carolina|South Dakota|Tennessee|Texas|Utah|Vermont|Virginia|Washington|West Virginia|Wisconsin|Wyoming"
INDIAN_STATES = "Andhra Pradesh|Arunachal Pradesh|Assam|Bihar|Chhattisgarh|Goa|Gujarat|Haryana|Himachal Pradesh|Jharkhand|Karnataka|Kerala|Madhya Pradesh|Maharashtra|Manipur|Meghalaya|Mizoram|Nagaland|Odisha|Punjab|Rajasthan|Sikkim|Tamil Nadu|Telangana|Tripura|Uttar Pradesh|Uttarakhand|West Bengal|Jammu and Kashmir"
OTHER_REGIONS = "Ontario|Quebec|British Columbia|Alberta|Nova Scotia|New Brunswick|Manitoba|Saskatchewan|Newfoundland and Labrador|New South Wales|Queensland|Northern Territory|South Australia|Western Australia|Tasmania|Staffordshire|Wiltshire|Nottinghamshire|Lancashire|Leicestershire|Hampshire"
COUNTRIES = "United States|United Kingdom|India|Nepal|Pakistan|Bangladesh|Sri Lanka|Nigeria|Kenya|Ghana|Uganda|Tanzania|South Africa|Canada|Australia|New Zealand|Vietnam|Thailand|Philippines|Malaysia|Indonesia|Honduras|Egypt|Brazil|Mexico|France|Germany|Spain|Ireland|England|Scotland|Wales|Zimbabwe|Zambia|Ethiopia"
US_ABBREVIATIONS = dict(
    zip(
        "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY".split(),
        US_STATES.split("|"),
    )
)
AU_ABBREVIATIONS = {
    "QLD": "Queensland",
    "NSW": "New South Wales",
    "VIC": "Victoria",
    "TAS": "Tasmania",
    "ACT": "Australian Capital Territory",
}


def find(pattern, text):
    return list(re.finditer(r"(?<!\w)(?:" + pattern + r")(?!\w)", text, re.I))


def number(value):
    if re.fullmatch(r"\d[\d,]*", value):
        return int(value.replace(",", ""))
    total = part = 0
    for token in re.split("[ -]+", value.lower()):
        if token in SMALL:
            part += SMALL[token]
        elif token in TENS:
            part += TENS[token]
        elif token == "hundred":
            part = (part or 1) * 100
        elif token == "thousand":
            total += (part or 1) * 1000
            part = 0
        elif token != "and":
            return None
    return total + part


def text_units(title, description, content, *, split_joined_sentences=False):
    from bs4 import BeautifulSoup

    units = []
    for field, raw in [("title", title), ("description", description), ("content", content)]:
        soup = BeautifulSoup(raw or "", "html.parser")
        for tag in soup(["nav", "aside", "script", "style", "ul", "ol"]):
            tag.decompose()
        blocks = soup.find_all(["p", "h1", "h2", "h3", "blockquote"])
        paragraphs = (
            [
                b.get_text(" ", strip=True)
                for b in blocks
                if b.find_parent(["p", "h1", "h2", "h3", "blockquote"]) is None
            ]
            if blocks
            else soup.get_text(" ", strip=True).splitlines()
        )
        for paragraph in paragraphs:
            if re.match(
                r"^(?:related (?:stories|articles)|read more|also read|the post .+appeared first|sign up for|get in touch|published on|legal (?:help|rights|options|implications)|what to do|how (?:we|to file|a lawyer)|contact (?:us|our)|if you or|anyone injured|when (?:a loved one|more than one))",
                paragraph,
                re.I,
            ):
                break
            if field == "content" and find(
                r"lawyer|attorney|free consultation|insurance claim|compensation|we reported|we previously reported|in another|similar crash|other crash|earlier this (?:month|year|week)|last (?:month|year|week)",
                paragraph,
            ):
                continue
            if (
                field == "content"
                and re.search(
                    r"\bin (?:January|February|March|April|May|June|July|August|September|October|November|December)\b(?!\s+\d)",
                    paragraph,
                )
                and not re.search(
                    r"\bin (?:January|February|March|April|May|June|July|August|September|October|November|December)\b",
                    clean_text(title) + " " + clean_text(description),
                )
            ):
                continue
            text = clean_text(paragraph)
            text = re.sub("[\u2010-\u2014\u2212]", "-", text)
            # Preserve dateline initials, a.m./p.m. and numeric times.
            protected = re.sub(
                r"\b(?:[A-Z]\.){1,3}|\b[ap]\.m\.", lambda m: m.group().replace(".", "\u2024"), text
            )
            protected = re.sub(
                r"\b(?:Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\.",
                lambda m: m.group().replace(".", "\u2024"),
                protected,
            )
            protected = re.sub(
                r"\b(?:Twp|Co|St|Ave|Rd|Mt|Dr|Blvd|Hwy)\.",
                lambda m: m.group().replace(".", "\u2024"),
                protected,
            )
            boundary = (
                r"(?<=[.!?])(?:\s+(?=[A-Z0-9])|(?=[A-Z]))"
                if split_joined_sentences
                else r"(?<=[.!?])\s+(?=[A-Z0-9])"
            )
            for sentence in re.split(boundary, protected):
                sentence = sentence.replace("\u2024", ".")
                if sentence:
                    units.append((field, sentence))
    return list(dict.fromkeys(units))


@dataclass
class Mention:
    value: int
    context: str
    approximate: bool = False
    total: bool = False
    individual: bool = False
    subtotal: bool = False


def casualty_mentions(sentence, outcome):
    outcome_pattern = (
        r"killed|dead|died|die|dies|fatalities|deaths|fatal injuries|fatally injured"
        if outcome == "fatalities"
        else r"injured|injuries|hurt|wounded"
    )
    # Including clauses are subsets, not independent totals.
    text = re.sub(r",\s*including\s+[^,;]+,", "", sentence, flags=re.I)
    text = re.sub(r",\s*\d{1,3}\s*,(?=\s*[A-Za-z])", " ", text)
    text = re.sub(r"(?<!\w)['‘’“”\"]|['‘’“”\"](?!\w)", " ", text)

    def current(match):
        if outcome != "injuries":
            return True
        if re.search(r"\bfatal(?:ly)?\b", match.group(), re.I):
            return False
        return not re.match(
            r"\s*,?\s*(?:and|then|later|subsequently)\s+(?:later\s+)?(?:he\s+|she\s+)?(?:died|succumbed)",
            text[match.end() :],
            re.I,
        )

    qualified_unit = rf"(?-i:[A-Z][a-z]+)(?:\s+(?-i:[A-Z][a-z]+))?\s+(?:devotees|pilgrims|nationals|tourists|workers|students)"
    patterns = [
        rf"(?P<n>{NUMBER})(?:\s+(?:{QUALIFIER}|{qualified_unit})){{0,7}}\s+(?:{outcome_pattern})\b"
    ]
    if outcome == "fatalities":
        patterns += [
            rf"(?:killed|kills|killing|claims?|claimed)\s+(?P<n>{NUMBER})(?:\s+(?:people|persons?|lives|men|women|children))?\b"
        ]
    else:
        patterns += [
            rf"(?:injured|injuring|hurt|wounded)\s+(?P<n>{NUMBER})\s+(?:people|persons?|men|women|children)\b"
        ]
    mentions = []
    for pattern in patterns:
        for m in re.finditer(r"(?<!\w)(?:" + pattern + r")(?!\w)", text, re.I):
            prefix = text[max(0, m.start() - 65) : m.start()]
            if re.search(r"including\s*$|among\s+(?:the\s+)?$|aged?\s*$", prefix, re.I):
                continue
            if re.search(r"not\s+$|no\s+$|could\s+have\s+$|would\s+have\s+$", prefix, re.I):
                continue
            if outcome == "injuries" and re.search(r"\bfatal(?:ly)?\b", m.group(), re.I):
                continue
            if not current(m):
                continue
            approximate = bool(
                re.search(
                    r"at least\s*$|more than\s*$|over\s*$|about\s*$|nearly\s*$|up to\s*$",
                    prefix,
                    re.I,
                )
            )
            approximate = approximate or bool(
                re.search(rf"(?:{NUMBER})\s*(?:-|to|or)\s*$", prefix, re.I)
            )
            value = number(m.group("n"))
            # "killed in 2024 died Monday" describes a calendar year, not
            # a casualty count. Keep genuine large counts with a people unit.
            if value is not None and 1900 <= value <= 2100:
                before_number = text[max(0, m.start("n") - 24) : m.start("n")]
                after_number = text[m.end("n") :]
                if re.search(
                    r"\b(?:in|since|during|year)\s*$", before_number, re.I
                ) and not re.match(
                    r"\s+(?:people|persons?|men|women|children|passengers?)\b", after_number, re.I
                ):
                    continue
            if value is not None:
                subtotal = bool(
                    find(
                        r"on impact|at the scene|at the spot|on the spot|later died|another|one more|died in hospital",
                        sentence,
                    )
                )
                if outcome == "injuries" and find(
                    r"serious|severe|critical|moderate|minor", m.group()
                ):
                    subtotal = True
                mentions.append(Mention(value, sentence, approximate, subtotal=subtotal))
    if outcome == "fatalities":
        for m in re.finditer(
            rf"(?:death toll|fatalities|number of deaths)\s+(?:(?:has |had )?(?:risen|rose|increased|climbed|stands|standing|now|is)\s+)*(?:to|at|of)?\s*(?P<n>{NUMBER})\b",
            text,
            re.I,
        ):
            mentions.append(Mention(number(m.group("n")), sentence, total=True))
    zero = (
        r"no (?:one |people )?(?:was |were )?(?:killed|dead|died)|no (?:reported )?(?:deaths|fatalities)|nobody (?:was )?(?:killed|died)"
        if outcome == "fatalities"
        else r"no (?:one |people )?(?:was |were )?(?:injured|hurt)|no (?:reported )?injuries|nobody (?:was )?(?:hurt|injured)"
    )
    if find(zero + r"|no casualties", text):
        mentions.append(Mention(0, sentence))
    singular = r"(?:a |an |the )?(?:(?:adult|elderly|young|teenage)\s+)?(?:woman|man|child|boy|girl|driver|passenger|pedestrian|bicyclist|cyclist|motorcyclist|teenager|deputy|bride(?:-to-be)?|father|mother|teen|grandmother|grandfather|toddler|infant|baby|husband|wife|detective|officer|person|rider|biker|leader|politician|official|resident|national|someone|somebody|he|she|another|\d{1,3}[- ]year[- ]old)"
    if not mentions:
        pair = rf"(?:driver and (?:a |the )?passenger|man and (?:a |the )?woman|husband and (?:a |the )?wife|mother and (?:a |the )?(?:child|daughter|son)|father and (?:a |the )?(?:child|daughter|son))\s+(?:were |was |both )?(?:{outcome_pattern})"
        if any(current(m) for m in find(pair, text)):
            mentions.append(Mention(2, sentence))
        elif any(
            current(m)
            for m in re.finditer(
                rf"\b{singular}\s+and\s+(?:a|an|another)\s+(?:(?:adult|elderly|young|teenage)\s+)?(?:woman|man|child|boy|girl|driver|passenger|pedestrian|cyclist)\s+(?:were |was |both )?(?:{outcome_pattern})",
                text,
                re.I,
            )
        ):
            mentions.append(Mention(2, sentence))
        elif any(
            current(m)
            for m in find(rf"{singular}\s+(?:{QUALIFIER}\s+){{0,6}}(?:{outcome_pattern})", text)
        ):
            mentions.append(Mention(1, sentence, individual=True))
        elif any(
            current(m)
            for m in find(
                rf"{singular}\s+(?:was\s+)?(?:struck|hit)\s+and\s+(?:{outcome_pattern})", text
            )
        ):
            mentions.append(Mention(1, sentence, individual=True))
    return mentions


def extract_casualties(units, result):
    mentions = {"fatalities": [], "injuries": []}
    eligible = []
    for field, sentence in units:
        if find(
            r"unclear whether|not known whether|does not indicate whether|no reports of|not confirmed|unconfirmed|no confirmation",
            sentence,
        ):
            continue
        if re.search(
            r"whether[^.;]{0,90}\b(?:was|were|is|are|suffered|sustained|got|had been|has been)\s+(?:(?:seriously|critically)\s+)?(?:injured|hurt|killed|dead|injuries)",
            sentence,
            re.I,
        ):
            continue
        if find(
            r"last year|years ago|annual|statistics|per year|nationwide|National Highway Traffic Safety Administration|NHTSA|in another|separate incident|previous crash|could have|would have|if a |if the ",
            sentence,
        ):
            continue
        if find(
            r"crash-history|traffic-fatality count|final tally|within \d+ days of a crash|recorded .{0,60}(?:deaths|fatalities)",
            sentence,
        ):
            continue
        if field == "content" and not find(
            IMPACT + r"|killed|injur(?:ed|ies)|died|hurt|death toll", sentence
        ):
            continue
        eligible.append(sentence)
        for outcome in mentions:
            mentions[outcome].extend(casualty_mentions(sentence, outcome))
    for outcome, values in mentions.items():
        if not values:
            continue
        result.evidence[outcome] = list(dict.fromkeys(m.context for m in values))
        if any(m.approximate for m in values):
            result.review_reasons.append(f"approximate_{outcome}")
            continue
        totals = {m.value for m in values if m.total}
        groups = {m.value for m in values if not m.individual and not m.subtotal}
        if not groups:
            groups = {m.value for m in values if not m.individual}
        candidates = totals or groups or {m.value for m in values}
        if len(candidates) == 1:
            value = next(iter(candidates))
            if totals and any(m.value > value for m in values):
                result.review_reasons.append(f"conflicting_{outcome}")
            else:
                setattr(result, outcome, value)
        else:
            result.review_reasons.append(f"conflicting_{outcome}")
    if any(
        not find(r"whether|unknown|unclear", s)
        and find(
            r"(?:injured|hurt).{0,80}(?:later died|succumbed)|(?:later died|succumbed).{0,60}(?:injuries|hospital)",
            s,
        )
        for s in eligible
    ):
        result.injuries = None
        result.review_reasons.append("injury_status_updated")
    linked_death = any(
        find(r"injur\w*|hurt|wounded", previous)
        and re.match(
            r"^(?:he|she|they)\s+(?:later|then|subsequently)\s+(?:died|succumbed)", following, re.I
        )
        for (_, previous), (_, following) in zip(units, units[1:])
    )
    lifecycle = linked_death or any(
        find(r"of them.{0,35}(?:died|succumbed)|injur\w*.{0,60}(?:later died|succumbed)", s)
        for s in eligible
    )
    if lifecycle:
        current_primary = [
            s
            for f, s in units
            if f in ("title", "description")
            and casualty_mentions(s, "fatalities")
            and casualty_mentions(s, "injuries")
        ]
        primary_i = [m for s in current_primary for m in casualty_mentions(s, "injuries")]
        values = {m.value for m in primary_i if not m.approximate}
        result.injuries = (
            next(iter(values))
            if len(values) == 1 and not any(m.approximate for m in primary_i)
            else None
        )
        result.review_reasons.append("injury_status_updated")
    for outcome in ("fatalities", "injuries"):
        endings = (
            r"killed|dead|died" if outcome == "fatalities" else r"injured|injuries|hurt|wounded"
        )
        vague = [
            s
            for _, s in units
            if re.search(
                rf"\b(?:several|multiple|many|numerous)\s+(?:other\s+)?(?:people|persons|passengers|occupants|victims|children)(?:\s+{QUALIFIER}){{0,5}}\s+(?:{endings})",
                s,
                re.I,
            )
        ]
        if vague:
            result.review_reasons.append("unquantified_" + outcome)
            if getattr(result, outcome) in (0, 1) or any(
                find(r"update\w*|subsequent\w*|later", s) for s in vague
            ):
                setattr(result, outcome, None)


def extract_scene(units, result):
    candidates = []
    explicit_cities = []
    road_values = []
    for field, sentence in units:
        if field == "content" and not find(IMPACT, sentence):
            continue
        if field == "content" and find(r"detour\w*|divert\w*|alternate route|diversion", sentence):
            continue
        if find(r"last year|years ago|previous crash|separate incident|related story", sentence):
            continue
        for match in re.finditer(
            rf"\b(?i:in|near|at|outside|north of|south of|east of|west of)\s+(?:(?i:the city of|city of)\s+)?((?:(?i:mid-|south |north |east |west ))?{NAME})",
            sentence,
        ):
            prefix = sentence[max(0, match.start() - 70) : match.start()]
            if re.search(
                r"\b(?:hospital|treated|lives?|resident|from|born|native|based|work(?:s|ed|ing)?|employed|stud(?:y|ies|ied|ying))\b[^.;]*$",
                prefix,
                re.I,
            ):
                continue
            place = match.group(1).strip()
            place = re.split(
                r"\s+(?:After|Before|Following|Claims|Leaves|Kills|Killed|Crash|Collision|Road Accident|Head-On|Wrong-Way|Hit-and-Run|Near|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday|Three-Vehicle|Two-Vehicle|Four-Vehicle)\b",
                place,
            )[0]
            if re.match(
                r"^(?:Crash|Collision|Chain|Flames|Scene|Accident|DUI|Wrong-Way|Two|Three|Four|Head|Fatal|Early|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday|November|December|Police|Hospital|Thanksgiving|SUV|Car|Bus|Truck|Motorcycle|Vehicle|Jeep|Lorry)\b",
                place,
            ):
                continue
            if re.search(r"city of", match.group(), re.I):
                explicit_cities.append((field, place))
            suffix = sentence[match.end() :]
            admin = re.match(r"\s+(county|district|township|village)\b", suffix, re.I)
            if admin:
                place += " " + admin.group(1)
                suffix = suffix[admin.end() :]
            region_suffix = re.match(
                rf"\.?\s*,\s*({US_STATES}|{INDIAN_STATES}|{OTHER_REGIONS}|"
                + "|".join([*US_ABBREVIATIONS, *AU_ABBREVIATIONS])
                + r")\b",
                suffix,
            )
            if region_suffix:
                place += ", " + region_suffix.group(1)
            candidates.append((field, place, sentence))
        header = re.match(r"^\s*(?:\[[^\]]+\]\s*)?([^:]{2,90}?)(?:\s+-\s+|:)", sentence)
        if (
            field == "title"
            and header
            and not find(
                IMPACT + r"|killed|injured|accused|rescued|man|woman|driver", header.group(1)
            )
            and (
                find(
                    r"County|"
                    + US_STATES
                    + "|"
                    + INDIAN_STATES
                    + "|"
                    + OTHER_REGIONS
                    + "|"
                    + COUNTRIES,
                    header.group(1),
                )
                or re.search(
                    r",\s*(?:" + "|".join([*US_ABBREVIATIONS, *AU_ABBREVIATIONS]) + r")\s*$",
                    header.group(1),
                )
            )
        ):
            header_place = re.split(
                r"\s+(?:Road Tragedy|Road Accident|wild weather)\b",
                header.group(1).strip(),
                flags=re.I,
            )[0]
            candidates.append((field, header_place, sentence))
        roads = [
            m.group()
            for m in re.finditer(
                r"\b(?:[AIMRNB]-?\d{1,4}|(?:SR|SH|US|NH)[- ]?\d{1,4}|(?:State (?:Road|Highway)|Highway|Interstate|Route)\s+\d+[A-Z]?)\b",
                sentence,
                re.I,
            )
        ]
        for m in re.finditer(
            rf"\b({ROAD_NAME})\s+(Road|Street|Avenue|Boulevard|Drive|Lane|Freeway|Highway|Parkway|Way|Pike|Turnpike|Causeway|Bypass|Rd|St|Ave|Blvd|Dr|Hwy|Pkwy)\b",
            sentence,
        ):
            suffix = sentence[m.end() :]
            if re.match(
                r"\s*(?:Patrol|Police|Department|Administration|Safety|\d)|-Thru", suffix, re.I
            ):
                continue
            if re.match(r"\s+(?:Accident|Tragedy|Crash)\b", suffix, re.I) and not re.search(
                r"\b(?:on|along)\b", sentence[: m.start()], re.I
            ):
                continue
            name = re.split(r"\b(?:on|at|near|in|after|before|along)\s+", m.group(), flags=re.I)[-1]
            name = re.sub(r"^.*(?:That Shut Down|Shuts Down)\s+", "", name)
            if re.match(r"^(?:Bike|Bus|Traffic|Emergency|Fast|Slow) (?:Lane|Way)\b", name):
                continue
            if not re.match(r"^(?:The |Police |Crash |Collision |A |Man |Woman )", name):
                roads.append(name)
        road_values.extend(roads)
    if road_values:
        roads = list(dict.fromkeys(road_values))
        result.road = " / ".join(roads)
        result.evidence["road"] = roads
    if candidates:
        preferred = (
            [c for c in candidates if c[0] == "title"]
            or [c for c in candidates if c[0] == "description"]
            or candidates
        )
        places = list(dict.fromkeys(c[1] for c in preferred))
        result.location_text = " / ".join(places)
        result.evidence["location_text"] = list(dict.fromkeys(f"{f}: {s}" for f, _, s in preferred))
        corroborated = []
        for field, place, sentence in candidates:
            if any(
                re.search(r"(?<!\w)" + re.escape(primary) + r"(?!\w)", place, re.I)
                for primary in places
            ):
                corroborated.append(place)
        scene = " ; ".join(dict.fromkeys(places + corroborated))
        region_lookup = {
            v.casefold(): v
            for v in (US_STATES + "|" + INDIAN_STATES + "|" + OTHER_REGIONS).split("|")
        }
        road_suffix = r"^\s+(?:Road|Street|Avenue|Boulevard|Drive|Lane|Freeway|Highway|Parkway|Bridge|County|District|Township|Twp|City|Village)\b"
        regions = list(
            dict.fromkeys(
                region_lookup[m.group().casefold()]
                for m in find(US_STATES + "|" + INDIAN_STATES + "|" + OTHER_REGIONS, scene)
                if not re.search(road_suffix, scene[m.end() :], re.I)
            )
        )
        codes = []
        for m in re.finditer(r",\s*([A-Z]{2,3})\b", scene):
            if m.group(1) in US_ABBREVIATIONS and m.group(1) != "WA":
                codes.append(US_ABBREVIATIONS[m.group(1)])
            elif m.group(1) in AU_ABBREVIATIONS:
                codes.append(AU_ABBREVIATIONS[m.group(1)])
            elif m.group(1) == "WA":
                result.review_reasons.append("ambiguous_region_code")
        if codes:
            regions = codes
        regions = list(dict.fromkeys(regions))
        country_lookup = {v.casefold(): v for v in COUNTRIES.split("|")}
        countries = list(
            dict.fromkeys(
                country_lookup[m.group().casefold()]
                for m in find(COUNTRIES, scene)
                if not re.search(road_suffix, scene[m.end() :], re.I)
            )
        )
        if any(m.group(1) in AU_ABBREVIATIONS for m in re.finditer(r",\s*([A-Z]{2,3})\b", scene)):
            countries.append("Australia")
        for m in re.finditer(r"\b(?:UAE|USA|UK)\b", scene):
            countries.append(
                {"UAE": "United Arab Emirates", "USA": "United States", "UK": "United Kingdom"}[
                    m.group()
                ]
            )
        if len(regions) == 1:
            result.region = regions[0]
            result.evidence["region"] = [scene]
            if regions[0] in US_STATES.split("|") and regions[0] not in ("Georgia", "Washington"):
                countries.append("United States")
            if regions[0] in INDIAN_STATES.split("|") and regions[0] not in ("Punjab",):
                countries.append("India")
        elif regions:
            result.review_reasons.append("ambiguous_region")
        countries = list(dict.fromkeys(countries))
        if len(countries) == 1:
            result.country = countries[0]
            result.evidence["country"] = [scene]
        elif countries:
            result.review_reasons.append("ambiguous_country")
        counties = list(
            dict.fromkeys(
                re.split(r"[’']s\s+", m.group(1))[-1]
                for m in re.finditer(rf"({NAME})\s+(?i:County|District)\b", scene)
            )
        )
        if len(counties) == 1:
            result.district = counties[0]
            result.evidence["district"] = [scene]
        cities = list(
            dict.fromkeys(
                name for field, name in explicit_cities if field in {c[0] for c in preferred}
            )
        )
        if len(cities) == 1:
            result.city = cities[0]
            result.evidence["city"] = [scene]
        elif cities:
            result.review_reasons.append("ambiguous_city")


def extract_english(title, description=None, content=None, *, published_at=None):
    if any(v is not None and not isinstance(v, str) for v in (title, description, content)):
        raise ValueError("title, description and content must be strings or null")
    result = AccidentExtraction(extraction_version=VERSION)
    units = text_units(title, description, content)
    extract_casualties(units, result)
    extract_scene(units, result)
    from .geography import infer_geography

    # Geo roles need separate clauses even when a publisher joins '.City'.
    geography_units = text_units(title, description, content, split_joined_sentences=True)
    infer_geography(geography_units, result)
    for field, sentence in units:
        if field != "title" and not find(IMPACT, sentence):
            continue
        occupied = []
        for label, pattern in VEHICLES:
            for match in find("(?:" + pattern + ")(?:s)?", sentence):
                if any(a <= match.start() and match.end() <= b for a, b in occupied):
                    continue
                if (
                    label in ("xe cứu thương", "xe cứu hỏa")
                    or find(r"police|patrol", sentence[max(0, match.start() - 20) : match.start()])
                ) and find(
                    r"arrived|responded|responding|dispatched|rushed|attended|transported", sentence
                ):
                    if not find(
                        r"collid\w*|crashed|struck|was hit|caught fire|overturned",
                        sentence[match.end() : match.end() + 60],
                    ):
                        occupied.append(match.span())
                        continue
                occupied.append(match.span())
                if label not in result.vehicles:
                    result.vehicles.append(label)
                result.evidence.setdefault("vehicles", []).append(
                    f"{field}: {match.group()} — {sentence}"
                )
        for label, pattern in INCIDENTS.items():
            for match in find(pattern, sentence):
                if find(
                    r"no |not |nearly |almost |could have |would have ",
                    sentence[max(0, match.start() - 25) : match.start()],
                ):
                    continue
                if label not in result.incident_types:
                    result.incident_types.append(label)
                result.evidence.setdefault("incident_types", []).append(
                    f"{field}: {match.group()} — {sentence}"
                )
    headline = clean_text(title)
    multi = bool(
        find(
            r"blotter|calls for service|incident log|separate(?:\s+\w+){0,2}\s+(?:crashes|collisions|accidents)|two crashes|multiple crashes|road crashes|series of crashes|in another (?:accident|crash)|(?:two|multiple|several)(?:\s+[\w-]+){0,3}\s+(?:calls|incidents|fires)|roundup|headlines",
            headline + " " + clean_text(description),
        )
    )
    multi = multi or bool(
        find(
            r"(?:two|three|four|five|[2-9]\d*)\s+(?:separate\s+)?(?:crashes|collisions|accidents)",
            headline + " " + clean_text(description),
        )
    )
    if multi:
        result.fatalities = result.injuries = None
        result.country = result.region = result.city = result.district = result.location_text = (
            result.road
        ) = None
        result.country_method = None
        result.review_reasons.append("multiple_events_in_article")
    texts = {
        name: " ".join(s for f, s in units if f == name)
        for name in ("title", "description", "content")
    }
    extract_temporal(
        result,
        texts["title"],
        texts["description"],
        texts["content"],
        language="en",
        published_at=published_at,
    )
    if multi:
        result.incident_date = result.incident_time_text = None
    if "xe hai bánh chưa rõ loại" in result.vehicles:
        result.review_reasons.append("ambiguous_bike_type")
    for name in ("fatalities", "injuries", "country"):
        if getattr(result, name) is None:
            result.review_reasons.append("missing_" + name)
    if not result.location_text and not result.road:
        result.review_reasons.append("missing_location")
    if not result.vehicles:
        result.review_reasons.append("missing_vehicles")
    if not result.incident_types:
        result.review_reasons.append("missing_incident_details")
    result.review_reasons = list(dict.fromkeys(result.review_reasons))
    result.evidence = {key: list(dict.fromkeys(values)) for key, values in result.evidence.items()}
    return result
