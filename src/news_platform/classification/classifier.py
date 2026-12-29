"""Single scope decision: accident, not_accident or uncertain. No priority gate."""

import re

from news_platform.config import Decision
from news_platform.preprocessing.article_normalization import clean_text
from .accident import classify_accident, normalize, has, ROAD_VEHICLE, IMPACT

VERSION = "bilingual-scope-v2-recall"


def classify_article(title=None, description=None, content=None, *, language="vi", link=None):
    if any(v is not None and not isinstance(v, str) for v in (title, description, content)):
        return Decision("uncertain", "invalid_text", "", VERSION)
    if language == "vi":
        decision = classify_accident(title, description, content)
        if decision.label == "accident":
            headline = normalize(title)
            opening = normalize(content)[:900]
            if (
                has(r"truy bắt", headline)
                or has(r"thông tin mới|cập nhật tình hình", headline)
                and has(r"nhập viện|bệnh nhân|điều trị|phẫu thuật", opening)
            ):
                return Decision(
                    "uncertain",
                    "report_or_followup_scope_unverified",
                    normalize(description)[:900],
                    VERSION,
                )
        if decision.label == "not_accident":
            headline = normalize(title)
            text = normalize(" ".join(v or "" for v in (title, description, content)))
            # Conflicting evidence is a scope review, never a keyword-only
            # exclusion. Keep the existing semantic exclusions otherwise.
            conflicting = (
                decision.reason == "aggregate_statistics"
                and has(ROAD_VEHICLE, text)
                and has(IMPACT, text)
                or decision.reason == "followup_excluded"
                and has(r"giải cứu|cứu nạn|cứu hộ", normalize(title))
                and has(r"mắc kẹt|kẹt trong cabin|biến dạng", text)
                and has(r"tai nạn giao thông|va chạm|tông|lật xe", text)
                or decision.reason == "object_near_miss"
                and has(r"đè|kê lên nóc|rơi trúng|đổ trúng", text)
                and has(ROAD_VEHICLE, text)
                or decision.reason
                in (
                    "followup_excluded",
                    "non_event_main_topic",
                    "no_specific_traffic_crash_evidence",
                )
                and not has(
                    r"khởi tố|truy tố|xét xử|tuyên án|bồi thường|thăm hỏi|tưởng niệm", headline
                )
                and (
                    has(ROAD_VEHICLE, headline)
                    and has(IMPACT, headline)
                    or has(r"giải cứu|cứu nạn|cứu hộ", headline)
                    and has(r"tài xế|ô tô|xe tải|xe đầu kéo", headline)
                    and has(r"mắc kẹt|ép chặt|dưới vực|giữa dòng lũ", text)
                )
            )
            if conflicting:
                return Decision("uncertain", "conflicting_road_incident_scope", text[:900], VERSION)
        return decision
    headline, lead, body = [
        re.sub("[\u2010-\u2014\u2212]", "-", clean_text(v).casefold())
        for v in (title, description, content)
    ]
    text = headline + ". " + lead

    def hit(pattern, value=text):
        return bool(re.search(r"(?<!\w)(?:" + pattern + r")(?!\w)", value))

    def result(label, reason):
        return Decision(label, reason, (headline + " | " + lead)[:900], VERSION)

    if language != "en" or not headline:
        return result("uncertain", "unsupported_language_or_missing_title")
    vehicle = r"cars?|vehicles?|trucks?|lorr(?:y|ies)|bus(?:es)?|minibus(?:es)?|minivans?|motorcycl\w*|motorbikes?|suvs?|vans?|pickups?|pedestrians?|cyclists?|bicycl\w*|scooters?|rickshaws?|matatus?|boda[- ]boda|okadas?|taxis?|two[- ]wheelers?|three[- ]wheelers?|drivers?|motorists?|bikers?|utes?|hgvs?|lgvs?|\d+[- ]wheelers?|e[- ]bikes?|sedans?|jeeps?|trailers?|bugg(?:y|ies)|dirt bikes?|coaches|coach|tuk[- ]tuks?"
    impact = r"crash(?:es|ed|ing)?|collisions?|collid(?:e|es|ed|ing)|pile[- ]?ups?|overturn(?:s|ed|ing)?|roll[- ]?overs?|roll(?:s|ed|ing)|hit[- ]and[- ]run|head[- ]on|rear[- ]end(?:ed)?|run over|ran over|struck|hit(?:s|ting)?|knocked down|rams|ramm(?:ed|ing)|plung(?:e|es|ed)|slam(?:s|med)? into|mishaps?|wreck(?:s|ed)?|smash(?:es|ed)?|plow(?:s|ed|ing)? into|plough(?:s|ed|ing)? into|swerv(?:e|es|ed|ing)|flip(?:s|ped|ping)|veer(?:s|ed|ing)? into"
    road = r"roads?|highways?|motorways?|freeways?|streets?|intersections?|traffic|expressways?|footpaths?|crosswalks?|roundabouts?|[aimr]-?\d{1,4}|nh[- ]?\d{1,4}|route \d{1,4}|dui|dwi|police pursuit|police chase"
    harm = r"kill(?:s|ed|ing)?|dead|deaths?|dies?|died|fatal(?:ly|ities|ity)?|casualt(?:y|ies)|perished|succumbed|critical|injur\w*|hurt|trapped|crushed|hospitali[sz]ed|rescued"
    concrete = hit(vehicle + "|" + road, headline) and hit(impact, headline)

    # Place names, insurers and court references can appear in fresh reporting.
    # A single exclusion keyword must not override an explicit incident title.
    def exclude(reason):
        return result(
            "uncertain" if concrete else "not_accident",
            "conflicting_incident_and_" + reason if concrete else reason,
        )

    if hit(
        r"how (?:to|do|does|long)|what (?:to|do|does|is)|who (?:is|do)|where do|can you sue|is .{0,70} legal|determining fault|legal guide|coverage options",
        headline,
    ):
        return result("not_accident", "advice_or_legal_information")
    if hit(
        r"how (?:to|do|does|long)|what (?:to|do|does|is)|who (?:is|do)|where do|can you sue|is .{0,70} legal|determining fault|insurance|injury claim|accident claims in|most dangerous roads|arm pain|compensation|legal guide|coverage options|obscure law",
        headline,
    ):
        return exclude("advice_or_legal_information")
    if hit(
        r"false (?:alarm|report)|call proves false|no (?:crash|collision) (?:occurred|found)",
        headline,
    ):
        return result("not_accident", "reported_incident_denied")
    # Headlines establish the main topic; historical crash mentions in leads do
    # not turn a sentencing, medical update or condolence story into a report.
    mixed_log = hit(r"blotter|police log|calls for service", headline)
    if (
        hit(r"announc\w*|offers?|grants?", headline)
        and hit(r"ex[- ]gratia|compensation", headline)
        and not hit(impact, re.split(r"announc\w*|offers?|grants?", headline, maxsplit=1)[0])
    ):
        return result("not_accident", "compensation_followup")
    if not mixed_log and hit(
        r"sentenced?|sentencing|trial|court|pleads?|pleaded|charged|charges|arrested|arrests?|bail|funeral|tributes?|condol\w*|ex[- ]gratia|compensation|identified|identif(?:y|ies)|cited|mourn\w*|prosecut\w*|detains?|jail|seeks? witnesses|new details emerge",
        headline,
    ):
        fresh_report = hit(impact, headline) and hit(
            r"killed|dies?|dead|injured|hurt|collides?|overturns?|pursuit ends", headline
        )
        followup_first = hit(
            r"mourn\w*|condol\w*|sentenc\w*|prosecut\w*|detains?|seeks? witnesses|new details emerge|medical examiner|victims? identified|gets? .{0,25}jail",
            headline,
        )
        if followup_first:
            return result("not_accident", "followup_main_topic")
        if not followup_first and hit(impact, headline) and not fresh_report:
            return result("uncertain", "report_or_legal_followup_ambiguous")
        if not fresh_report or followup_first:
            return result("not_accident", "followup_main_topic")
    if hit(
        r"dies? .{0,30}days? after|die[ds]? in hospital|honour the life|has been named",
        headline + " " + lead,
    ) and hit(impact, headline):
        return result("not_accident", "medical_followup")
    if hit(
        r"formula (?:1|one)|f1|motogp|nascar|grand prix|stock market|wall street|crypto|box office|crash[- ]course|crash course|auto show",
        headline,
    ):
        return exclude("non_road_primary_topic")
    mixed_log = hit(r"blotter|police log|calls for service", headline)
    if hit(r"flight|airport|air traffic|aviation", headline) and not hit(vehicle, headline):
        return exclude("aviation_primary_topic")
    if (
        not mixed_log
        and hit(r"plane|aircraft|helicopter|boat|ferry|ship|train", headline)
        and hit(impact, headline)
        and not hit(vehicle, headline)
    ):
        return result("not_accident", "outside_road_scope")
    if hit(r"near[- ]miss|almost (?:hit|crashed)|narrowly (?:avoids?|escaped)", headline):
        return result("uncertain", "possible_near_miss_needs_context")
    if hit(r"race[- ]car|race track|racetrack|speedway|practice lap|racing circuit", lead) and hit(
        impact, headline
    ):
        return exclude("motorsport_context")
    if hit(r"breaks silence|health update|discharged from hospital", headline) and hit(
        impact, text
    ):
        return result("uncertain", "possible_medical_followup")
    if hit(r"roundup|headlines|recap|be the judge|clean(?:ing)? up", headline):
        return result("uncertain", "mixed_primary_topics")
    # Datelines such as "S.C. (WBTW)" contain periods before the actual lead.
    first_lead = " ".join(lead.split()[:60])
    if hit(r"shot|shooting|stabbed|raped|gang[- ]raped|sexual assault", first_lead):
        return exclude("violent_crime_primary_topic")
    if (
        lead.startswith(("'", '"', "‘", "“"))
        and len(lead.split()) < 40
        and not hit(impact + "|" + vehicle + "|" + road, lead)
    ):
        return result("uncertain", "quotation_only_scope_unverified")
    if hit(
        r"road deaths|road fatalities|(?:car accident|crash) statistics|annual report|safety tips|how to prevent|plan to curb|industrial action|drone attacks?",
        headline,
    ):
        return exclude("statistics_or_prevention")
    # Require incident and road participant in the same sentence. This avoids
    # pairing unrelated RSS recommendations with a vehicle elsewhere in a feed.
    sentences = [headline] + re.split(r"[.!?]\s+|[\r\n]+", lead)
    for sentence in sentences:
        if hit(vehicle + "|" + road, sentence) and hit(impact, sentence):
            if hit(
                r"could|might|would|risk of|simulation|drill|prevent|charged|sentenced|years? ago|taser|burglary|steal|theft|statistic\w*|shot|shooting|missile|drone|airstrike|auto show|crashes out on",
                sentence,
            ):
                continue
            if hit(r"hit(?:s|ting)?", sentence) and not hit(
                r"crash\w*|colli\w*|hit[- ]and[- ]run|hit by|hit(?:s|ting)? (?:a |an |the |his |her |their )?(?:car|truck|vehicle|tree|guardrail|bridge|manhole|motorcycl\w*|scooter|pedestrian)|hit (?:and killed|while crossing)|pedestrian.{0,80}hit|struck|knocked down|overturn\w*|roll\w*|pile[- ]?up|run over|ramm\w*|plung\w*|head[- ]on|smash\w*|wreck\w*|mishap",
                sentence,
            ):
                continue
            return result("accident", "reported_road_impact")
        if (
            hit(road, sentence)
            and hit(r"accident", sentence)
            and not hit(r"could|risk|prevent|statistics|safety|annual", sentence)
        ):
            return result("accident", "reported_road_accident")
        if hit(vehicle, sentence) and hit(
            r"(?:tree|rock|boulder).{0,45}(?:falls?|fell|lands?|landed|crush\w*)", sentence
        ):
            return result("accident" if hit(road, text) else "uncertain", "object_struck_vehicle")
    if hit(
        impact
        + "|"
        + vehicle
        + "|"
        + road
        + r"|accidents?|tractors?|coach(?:es)?|passengers?|commuters?",
        text + " " + body,
    ):
        return result("uncertain", "road_or_incident_evidence_incomplete")
    if hit(
        r"police (?:blotter|log|calls)|calls for service|flood\w*|storm\w*|fire|rescue|heavy rain|wind gusts|tree down|fallen tree|landslide",
        text,
    ):
        return result("uncertain", "mixed_incident_report")
    if (
        len(lead.split()) < 12
        or lead == headline
        or not lead
        or re.search(
            r"^(?:the post |this post |this report contains public information|read (?:the )?full|click here|details to follow)",
            lead,
        )
    ):
        return result("uncertain", "insufficient_rss_evidence")
    if hit(harm, text + " " + body) and not hit(
        r"shooting|shot|stab\w*|murder\w*|cancer|surgery|hospital treatment|war|missile|drone|heart (?:attack|transplant)|food poisoning|dog attack",
        text,
    ):
        return result("uncertain", "casualties_without_clear_cause")
    return result("not_accident", "rss_primary_topic_without_road_incident")
