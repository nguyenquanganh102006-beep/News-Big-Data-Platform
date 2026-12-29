from dataclasses import asdict
import html
import json
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
import unicodedata

from bs4 import BeautifulSoup
import polars as pl

from news_platform.config import (
    DEBUG,
    FILTERED_DATA_DIR,
    EXTRACT_SOURCES,
    EXTRACT_OUTPUT_DIR,
    EXTRACT_SCHEMA,
    AccidentExtraction,
    PROVINCE_ALIASES,
    VEHICLE_PATTERNS,
    INCIDENT_PATTERNS,
    NUMBER_WORDS,
    NUMBER_PATTERN,
    CASUALTY_PATTERNS,
    SINGULAR_SUBJECT,
    ADMIN_NAME_PATTERN,
    VEHICLE_SPECIFIC_PATTERN,
    CASUALTY_UNIT,
    APPROXIMATE_PATTERN,
    NON_SCENE_PATTERN,
    LOCATION_CONTEXT_PATTERN,
    ROAD_PREFIX_PATTERN,
    ADMIN_PREFIXES,
    FACT_NEGATION_PATTERN,
    HYPOTHETICAL_PATTERN,
    MULTI_EVENT_PATTERN,
    CasualtyMention,
    SCENE_PATTERN,
    SUBJECT_ALIASES,
    DISJOINT_GROUP_PATTERN,
    VICTIM_AGE_PATTERN,
    NEAR_MISS_PATTERN,
    DISJOINT_ROLE_PAIRS,
    ArticleLocation,
    ARTICLE_LOCATION_SCHEMA,
    VNEXPRESS_EXTRACT_VERSION,
)
from .vnexpress import fetch_vnexpress_locations


def clean_text(value: str | None) -> str:
    if value is not None and not isinstance(value, str):
        raise ValueError("title and description must be strings or null")
    text = BeautifulSoup(html.unescape(value or ""), "html.parser").get_text(" ", strip=True)
    return re.sub(r"\s+", " ", unicodedata.normalize("NFC", text)).strip()


def _protect_admin_abbreviations(text: str) -> str:
    return re.sub(r"\b(TP|P|Q)\.\s+", r"\1  ", text, flags=re.I)


def clause_prefix(text: str, position: int) -> str:
    return re.split(
        r"[,;!?\n]|\.(?:\s|$)|\b(?:nhưng|tuy nhiên|song)\b",
        _protect_admin_abbreviations(text[:position]),
        flags=re.I,
    )[-1]


def is_non_scene(text: str, position: int) -> bool:
    sentence = re.split(r"[;!?]|\.(?:\s|$)", _protect_admin_abbreviations(text[:position]))[-1]
    # A residence/hospital location can continue after a comma into its province.
    context = re.split(SCENE_PATTERN, sentence, flags=re.I)[-1].replace(",", " ")
    return bool(re.search(NON_SCENE_PATTERN, context, re.I))


def has_incident_context(text: str) -> bool:
    """Shared vocabulary for scene evidence, including fires and road impacts."""
    return bool(
        re.search(
            r"xảy ra|tai nạn|hiện trường|đoạn (?:qua|thuộc)|qua địa bàn|"
            r"địa phận|khu vực trên thuộc|khi (?:vừa )?đến|khi (?:vừa )?qua|mất kiểm soát|sụp hố|"
            + "|".join(f"(?:{p})" for p in INCIDENT_PATTERNS.values()),
            text,
            re.I,
        )
    )


def extract_locations(text: str, result: AccidentExtraction) -> None:
    candidates = {}
    for province, aliases in PROVINCE_ALIASES.items():
        for alias in aliases:
            for match in re.finditer(r"(?<!\w)" + re.escape(alias) + r"(?!\w)", text, flags=re.I):
                if not alias.casefold().startswith("tp") and re.search(
                    r"\bTP\.\s*$", text[: match.start()], re.I
                ):
                    continue  # The complete TP. alias handles this location and its road context.
                if re.search(
                    r"\b(?:công an|cảnh sát|đội CSGT)\s+(?:TP\.?\s*)?$", text[: match.start()], re.I
                ):
                    continue
                if re.search(
                    r"\bhướng\s+[^,;.!?]{0,55}[-–]\s*(?:TP\.?\s*)?$", text[: match.start()], re.I
                ):
                    continue
                prefix = clause_prefix(text, match.start())
                if is_non_scene(text, match.start()):
                    continue
                # Exclude a province used as a road's name or endpoint; allow '... tại Hà Nội'.
                road = re.search(ROAD_PREFIX_PATTERN, prefix, flags=re.I)
                in_route = re.search(r"(?:cao tốc|quốc lộ|đường|đại lộ)\b", prefix, flags=re.I)
                explicit = re.search(LOCATION_CONTEXT_PATTERN, prefix, flags=re.I)
                title_start = match.start() == 0 and bool(
                    re.match(r"\s*(?::|[-–])", text[match.end() :])
                )
                alias_city = bool(re.match(r"tp\.?|tphcm", alias, flags=re.I))
                recent = text[max(0, match.start() - 130) : match.start()]
                scene_nearby = re.search(
                    r"xảy ra|va chạm|tai nạn|đoạn qua|đoạn thuộc địa phận|trên (?:đường|cao tốc)|qua địa bàn|khi đến|sụp hố|trượt ngã",
                    recent,
                    re.I,
                )
                local_admin = re.search(
                    r"(?:xã|phường|thị trấn|địa phận)\s+[^,()]{1,50}[^)]*$", recent, re.I
                )
                named_scene = re.search(
                    r"\b(?:cầu|quốc lộ|QL|cao tốc|đường|ngã tư|ngã ba|giao lộ|vòng xuyến|nút giao)\s+[^,;()!?]{1,70}\(\s*$",
                    recent,
                    re.I,
                )
                # A province in parentheses qualifies the named scene. The
                # residence/plate/route guards above still take precedence.
                parenthetical_scene = bool(
                    re.search(r"\(\s*$", recent)
                    and (
                        scene_nearby or local_admin or (named_scene and has_incident_context(text))
                    )
                )
                trailing_scene = bool(re.search(r",\s*$", recent) and (scene_nearby or local_admin))
                body_dateline = bool(match.start() == 0 and has_incident_context(text[:220]))
                if road or (
                    in_route
                    and not explicit
                    and not (parenthetical_scene or trailing_scene or body_dateline)
                ):
                    continue
                if (
                    explicit
                    or title_start
                    or alias_city
                    or parenthetical_scene
                    or trailing_scene
                    or body_dateline
                ):
                    candidates[province] = match.group()
    if len(candidates) == 1:
        result.province = next(iter(candidates))
        result.evidence["province"] = list(candidates.values())
    elif candidates:
        result.review_reasons.append("ambiguous_province")
    for field, prefix in ADMIN_PREFIXES.items():
        matches = []
        for match in re.finditer(
            r"(?<!\w)(?i:" + prefix + r")\s+(" + ADMIN_NAME_PATTERN + r")(?!\w)", text
        ):
            before = clause_prefix(text, match.start())
            if is_non_scene(text, match.start()):
                continue
            if field == "ward" and re.search(r"\bthị\s+$", before, flags=re.I):
                continue
            tokens = match.group(1).split()
            name_tokens = []
            for token in tokens:
                if not token[0].isupper() and not token.isdigit():
                    break
                name_tokens.append(token)
            if name_tokens:
                name = " ".join(name_tokens)
                matches.append((name, match.group()[: match.group().index(match.group(1))] + name))
        names = {name for name, _ in matches}
        if len(names) == 1:
            setattr(result, field, next(iter(names)))
            result.evidence[field] = [evidence for _, evidence in matches]
        elif names:
            result.review_reasons.append(f"ambiguous_{field}")


def parse_number(value: str) -> int | None:
    value = value.casefold().strip()
    if re.fullmatch(r"\d+", value):
        return int(value)
    if re.fullmatch(r"\d{1,3}(?:[.,]\d{3})+", value):
        return int(value.replace(".", "").replace(",", ""))
    tokens = value.split()
    if len(tokens) == 1:
        return NUMBER_WORDS.get(tokens[0])
    hundreds = 0
    if len(tokens) >= 2 and tokens[1] == "trăm" and tokens[0] in NUMBER_WORDS:
        hundreds = NUMBER_WORDS[tokens[0]] * 100
        tokens = tokens[2:]
        if not tokens:
            return hundreds
        if tokens[0] in ("linh", "lẻ"):
            tokens = tokens[1:]
            return (
                hundreds + NUMBER_WORDS[tokens[0]]
                if len(tokens) == 1 and tokens[0] in NUMBER_WORDS
                else None
            )
    if tokens and tokens[0] == "mười":
        rest = tokens[1:]
        if not rest or (len(rest) == 1 and rest[0] in NUMBER_WORDS and NUMBER_WORDS[rest[0]] < 10):
            return hundreds + 10 + (NUMBER_WORDS[rest[0]] if rest else 0)
    if (
        len(tokens) in (2, 3)
        and tokens[0] in NUMBER_WORDS
        and 2 <= NUMBER_WORDS[tokens[0]] <= 9
        and tokens[1] == "mươi"
    ):
        if len(tokens) == 2 or (tokens[2] in NUMBER_WORDS and NUMBER_WORDS[tokens[2]] < 10):
            return (
                hundreds
                + NUMBER_WORDS[tokens[0]] * 10
                + (NUMBER_WORDS[tokens[2]] if len(tokens) == 3 else 0)
            )
    return None


def is_negated(text: str, start: int, end: int) -> bool:
    before = clause_prefix(text, start)
    sentence_before = re.split(r"[;!?]|\.(?:\s|$)", text[:start])[-1]
    if re.search(HYPOTHETICAL_PATTERN, sentence_before, flags=re.I):
        return True
    before = re.sub(r"suýt (?:chết|tử vong)", " ", before, flags=re.I)
    return bool(re.search(FACT_NEGATION_PATTERN, before, flags=re.I))


def casualty_mentions(text: str, outcome: str) -> list[CasualtyMention]:
    mentions = []
    travel = r"(?:(?:đi|điều khiển) xe (?:mô tô|máy|đạp điện|đạp)|đi bộ|trên xe)\s+"
    pattern = rf"\b(?P<number>{NUMBER_PATTERN})\s+(?:(?P<subject>{CASUALTY_UNIT})\s+)?(?:khác\s+)?(?:{VICTIM_AGE_PATTERN})?(?:{travel})?(?:(?:đã|bị|đều|cũng|được xác định)\s+)*(?:{outcome})\b"
    for match in re.finditer(pattern, text, flags=re.I):
        before = clause_prefix(text, match.start())
        if re.search(r"(?:lớp|khối|sinh năm|tuổi|quốc lộ|tỉnh lộ|QL|TL)\s*$", before, re.I):
            continue
        if re.search(APPROXIMATE_PATTERN, before, flags=re.I) or is_negated(
            text, match.start(), match.end()
        ):
            continue
        number = parse_number(match.group("number"))
        if number is not None:
            coordinated = re.search(
                rf"\b(?:(?P<n>{NUMBER_PATTERN})\s+)?(?P<role>{SINGULAR_SUBJECT})\s+(?:cùng(?: với)?|và)\s*$",
                before,
                re.I,
            )
            if coordinated:
                left = parse_number(coordinated.group("n")) if coordinated.group("n") else 1
                if left is not None:
                    number += left
            subgroup = bool(
                re.search(r"danh tính\s*$", before, re.I)
                or re.search(outcome, text[: match.start()], re.I)
                and (
                    re.search(r"trong (?:đó|số)(?:\s+có)?\s*$", before, re.I)
                    or "còn lại" in match.group().casefold()
                    and re.search(r"trong số", text[: match.start()], re.I)
                )
            )
            if outcome == CASUALTY_PATTERNS["injuries"] and re.match(
                r"\s*(?:nặng|nghiêm trọng)?\s*(?:và|rồi|sau đó)\s+(?:đã\s+)?(?:tử vong|thiệt mạng|chết)",
                text[match.end() :],
                re.I,
            ):
                continue
            mentions.append(
                CasualtyMention(
                    number,
                    match.group(),
                    match.start(),
                    match.end(),
                    subtotal=subgroup,
                    total=bool(
                        re.search(
                            r"(?:tổng(?: cộng)?|số (?:người|nạn nhân)[^,;]*|tăng lên|lên tới)\s*$",
                            before,
                            re.I,
                        )
                    ),
                    incremental=bool(re.search(r"thêm\s*$", before, re.I)),
                )
            )
    # Outcome-first phrasing: 'làm chết 2 người', 'bị thương 3 người'.
    reverse = rf"(?:{outcome})\s+(?:(?:lên|cho)\s+)?(?P<number>{NUMBER_PATTERN})(?:\s+(?:{CASUALTY_UNIT}))?\b"
    for match in re.finditer(reverse, text, flags=re.I):
        if any(match.start() < m.end and match.end() > m.start for m in mentions):
            continue
        if is_negated(text, match.start(), match.end()):
            continue
        number = parse_number(match.group("number"))
        if number is not None:
            before = clause_prefix(text, match.start())
            if re.search(APPROXIMATE_PATTERN, before, re.I):
                continue
            mentions.append(
                CasualtyMention(
                    number,
                    match.group(),
                    match.start(),
                    match.end(),
                    total=bool(re.search(r"(?:tổng|số người|số nạn nhân)", before, re.I)),
                )
            )
    for match in re.finditer(
        rf"\b(?P<subject>{SINGULAR_SUBJECT})\s+(?:(?:đã|bị|cũng)\s+)*(?:{outcome})\b",
        text,
        flags=re.I,
    ):
        if any(match.start() < m.end and match.end() > m.start for m in mentions):
            continue
        before = clause_prefix(text, match.start())
        if match.group("subject").casefold() == "nạn nhân" and re.match(
            r"\s+(?:là|gồm)\b", text[match.end() :], re.I
        ):
            continue
        if re.search(rf"(?:{NUMBER_PATTERN}|các|những|nhiều|cả)\s*$", before, re.I) or is_negated(
            text, match.start(), match.end()
        ):
            continue
        subject = match.group("subject").casefold()
        mentions.append(
            CasualtyMention(
                1,
                match.group(),
                match.start(),
                match.end(),
                subject=SUBJECT_ALIASES.get(subject, subject),
            )
        )
    for match in re.finditer(
        rf"không (?:có )?(?:ai|người(?: nào)?)\s+(?:bị\s+)?(?:{outcome})", text, flags=re.I
    ):
        mentions.append(CasualtyMention(0, match.group(), match.start(), match.end()))
    for match in re.finditer(rf"không làm ai\s+(?:bị\s+)?(?:{outcome})", text, re.I):
        mentions.append(CasualtyMention(0, match.group(), match.start(), match.end()))
    for match in re.finditer(
        r"không (?:(?:có|gây|bị|ghi nhận) )?(?:thương vong|thiệt hại về người)", text, flags=re.I
    ):
        mentions.append(CasualtyMention(0, match.group(), match.start(), match.end()))
    # Explicit singular noun phrases missed by the original role vocabulary.
    singular = rf"(?:một\s+)?(?:{SINGULAR_SUBJECT}|cô gái|bé gái|bé trai|người lái xe|nữ tài xế|nam tài xế|phụ nữ)"
    age_pattern = VICTIM_AGE_PATTERN.removesuffix(r"\s+")
    travel_pattern = travel.removesuffix(r"\s+")
    bridge = rf"(?:\s+lớp\s+\d+[A-Z]?)?(?:\s+(?:{age_pattern}))?(?:\s+(?:{travel_pattern}))?(?:\s+(?:bị (?:ô tô|xe tải|xe máy|xe đầu kéo|xe buýt|xe khách) (?:tông|cán|đâm)(?: trúng)?|chạy ngang qua đường cao tốc|ngồi bên đường))?"
    for match in re.finditer(
        rf"\b{singular}{bridge}\s+(?:đã\s+|bị\s+)?(?:{outcome})\b", text, re.I
    ):
        if any(match.start() < m.end and match.end() > m.start for m in mentions):
            continue
        before = clause_prefix(text, match.start())
        if match.group().casefold().startswith("nạn nhân") and re.match(
            r"\s+(?:là|gồm)\b", text[match.end() :], re.I
        ):
            continue
        if re.search(rf"(?:{NUMBER_PATTERN}|các|những|nhiều|cả)\s*$", before, re.I) or is_negated(
            text, match.start(), match.end()
        ):
            continue
        mentions.append(
            CasualtyMention(1, match.group(), match.start(), match.end(), subject="singular_person")
        )
    # One explicit person may carry age/travel modifiers before the predicate.
    # Never bridge a sentence boundary, a second actor or a counted group.
    for predicate in re.finditer(rf"\b(?:{outcome})\b", text, re.I):
        if any(predicate.start() < m.end and predicate.end() > m.start for m in mentions):
            continue
        people = list(re.finditer(rf"\b(?:{SINGULAR_SUBJECT})\b", text[: predicate.start()], re.I))
        if not people:
            continue
        person = people[-1]
        gap = text[person.end() : predicate.start()]
        before = clause_prefix(text, person.start())
        if len(gap) > 100 or re.search(r"[.!?;]|\b(?:và|cùng)\b", gap, re.I):
            continue
        if re.search(
            rf"(?:{NUMBER_PATTERN}|các|những|nhiều|cả|một số|hàng loạt|hàng chục)\s*$", before, re.I
        ):
            continue
        if re.search(rf"\b(?:{NUMBER_PATTERN})\s+(?:{CASUALTY_UNIT})\b", gap, re.I):
            continue
        if is_negated(text, predicate.start(), predicate.end()):
            continue
        if person.group().casefold() == "nạn nhân" and re.match(
            r"\s+(?:là|gồm)\b", text[predicate.end() :], re.I
        ):
            continue
        mentions.append(
            CasualtyMention(
                1,
                text[person.start() : predicate.end()],
                person.start(),
                predicate.end(),
                subject="singular_person",
            )
        )
    if outcome == CASUALTY_PATTERNS["injuries"]:
        current = []
        for m in mentions:
            tail = re.sub(r"\b(?:TP|P|Q)\.", lambda x: x.group().replace(".", ""), text[m.end :])
            tail = re.split(r"[.!?;]", tail, maxsplit=1)[0][:180]
            death = re.search(CASUALTY_PATTERNS["fatalities"], tail, re.I)
            if m.count and death:
                between = tail[: death.start()]
                other = re.search(
                    r"\b(?:người khác|nạn nhân khác|tài xế khác|một (?:người|nạn nhân)|(?:và|còn|trong khi)\s+(?:"
                    + SINGULAR_SUBJECT
                    + r"))\b",
                    between,
                    re.I,
                )
                other = other or re.search(
                    r"(?:,|và|còn|trong khi)\s+(?:"
                    + NUMBER_PATTERN
                    + r")\s*(?:(?:"
                    + CASUALTY_UNIT
                    + r")\s*)?$",
                    between,
                    re.I,
                )
                negated = re.search(r"không(?: có)?(?: ai| người(?: nào)?)?\s*$", between, re.I)
                if not other and not negated:
                    continue
            current.append(m)
        mentions = current
    return mentions


def resolve_mentions(mentions: list[CasualtyMention], text: str) -> tuple[int | None, bool]:
    mentions = [m for m in mentions if not m.subtotal]
    if not mentions:
        return None, False
    if {m.count for m in mentions} == {0}:
        return 0, False
    totals = {m.count for m in mentions if m.total}
    if len(totals) == 1:
        total = next(iter(totals))
        return (total, False) if all(m.count <= total for m in mentions) else (None, True)
    if any(m.incremental for m in mentions):
        return None, True
    # Distinct explicit roles may be added; repeated mentions of the same role cannot.
    if all(m.subject for m in mentions):
        roles = [m.subject for m in mentions]
        if len(roles) == 2 and frozenset(roles) in DISJOINT_ROLE_PAIRS:
            return sum(m.count for m in mentions), False
        return (1, False) if len(mentions) == 1 else (None, True)
    if (
        len(mentions) == 2
        and all(not m.subject for m in mentions)
        and re.search(DISJOINT_GROUP_PATTERN, text, re.I)
    ):
        return sum(m.count for m in mentions), False
    if len(mentions) == 1:
        return mentions[0].count, False
    # Multiple separate numeric groups are ambiguous even when their counts agree.
    return None, True


def extract_casualties(headline: str, lead: str, result: AccidentExtraction) -> None:
    for field, outcome in CASUALTY_PATTERNS.items():
        head = casualty_mentions(headline, outcome)
        body = casualty_mentions(lead, outcome)
        head_value, head_ambiguous = resolve_mentions(head, headline)
        body_value, body_ambiguous = resolve_mentions(body, lead)
        counts = {v for v in (head_value, body_value) if v is not None}
        value = next(iter(counts)) if len(counts) == 1 else None
        ambiguous = head_ambiguous or body_ambiguous or len(counts) > 1
        # Updates without an explicit final total must not reuse a stale headline count.
        if re.search(r"\b(?:thêm|nâng (?:tổng )?số|tăng lên)\b", lead, re.I) and re.search(
            outcome, lead, re.I
        ):
            totals = {m.count for m in body if m.total}
            if len(totals) == 1:
                value, ambiguous = next(iter(totals)), False
            else:
                ambiguous = True
        if ambiguous:
            value = None
            result.review_reasons.append(f"conflicting_{field}")
        setattr(result, field, value)
        if re.search(
            rf"\b(?:nhiều|một số|hàng chục|hàng loạt)\s+(?:(?:{CASUALTY_UNIT})\s+)?(?:{outcome})",
            headline + " " + lead,
            re.I,
        ):
            result.review_reasons.append("unquantified_" + field)
        approximate = re.search(
            rf"(?:ít nhất|hơn|khoảng|gần|trên|dưới)\s+(?:{NUMBER_PATTERN})\s+(?:(?:{CASUALTY_UNIT})\s+)?(?:{outcome})",
            headline + " " + lead,
            re.I,
        )
        if approximate:
            setattr(result, field, None)
            result.review_reasons.append("approximate_" + field)
            result.evidence.setdefault(field, []).append(approximate.group())
        if head or body:
            result.evidence[field] = list(
                dict.fromkeys(result.evidence.get(field, []) + [m.evidence for m in head + body])
            )


def article_paragraphs(content: str | None) -> list[str]:
    """Keep paragraph boundaries and discard explicit related-story trailers."""
    if content is not None and not isinstance(content, str):
        raise ValueError("content must be a string or null")
    soup = BeautifulSoup(html.unescape(content or ""), "html.parser")
    for tag in soup.find_all(["script", "style", "aside", "nav"]):
        tag.decompose()
    paragraphs = []
    for raw in soup.get_text("\n", strip=True).splitlines():
        paragraph = clean_text(raw)
        if re.match(
            r"^(?:TTO\s*[-–]|Đọc thêm\b|Xem thêm\b|Tin liên quan\b|Bài liên quan\b)",
            paragraph,
            re.I,
        ):
            break
        if re.search(
            r"là những (?:thông tin|vụ việc)|trong bản tin (?:tai nạn|TNGT)", paragraph, re.I
        ):
            break
        if re.search(
            r"so với|theo thống kê|số liệu.*năm ngoái|bình quân|tổ chức lễ tang|tiễn biệt|phúng điếu",
            paragraph,
            re.I,
        ):
            continue
        if paragraph and paragraph not in paragraphs:
            paragraphs.append(paragraph)
        if re.search(r"/\.\s*$", paragraph):
            break
    return paragraphs


def supplement_body(result: AccidentExtraction, content: str) -> None:
    paragraphs = article_paragraphs(content)
    # Related-story text without an explicit marker cannot safely be assigned to
    # the current event. Conflicts remain null rather than selecting a maximum.
    parts = [_extract_vietnamese(p) for p in paragraphs]
    multi = any("multiple_events_in_article" in p.review_reasons for p in parts)
    if multi:
        result.review_reasons.append("multiple_events_in_article")
    for field in ("province", "district", "ward", "fatalities", "injuries"):
        location = field in ("province", "district", "ward")
        eligible = [
            (p, raw)
            for p, raw in zip(parts, paragraphs)
            if not location
            or re.search(
                r"xảy ra|đoạn (?:qua|thuộc)|qua địa bàn|địa phận|khu vực trên thuộc|"
                r"khi (?:vừa )?đến|khi (?:vừa )?qua|hiện trường|tông|đâm|lật|gãy|"
                r"bốc cháy|cháy rụi|mất kiểm soát|sụp hố",
                raw,
                re.I,
            )
        ]
        if not location and "unquantified_" + field in result.review_reasons:
            eligible = [(p, raw) for p, raw in eligible if getattr(p, field) != 1]
        candidates = {
            getattr(p, field)
            for p, raw in eligible
            if getattr(p, field) is not None
            and (
                location
                or getattr(p, field) != 0
                or re.search(
                    r"không (?:có|ghi nhận) thương vong|không (?:có )?(?:ai|người nào)\b", raw, re.I
                )
            )
        }
        existing = getattr(result, field)
        if existing is not None:
            candidates.add(existing)
        if not location and existing is not None:
            candidates = {existing} | {
                getattr(p, field)
                for p, raw in eligible
                if getattr(p, field) is not None
                and not (
                    getattr(p, field) < existing
                    and (
                        re.search(
                            r"tại chỗ|tại hiện trường|trong số|trong đó|cấp cứu.*tử vong", raw, re.I
                        )
                        or all(m.subject for m in casualty_mentions(raw, CASUALTY_PATTERNS[field]))
                    )
                )
            }

        def unresolved(p, raw):
            if f"approximate_{field}" in p.review_reasons:
                return True
            conflict = (
                f"conflicting_{field}" in p.review_reasons
                or f"ambiguous_{field}" in p.review_reasons
            )
            if conflict and not location and existing is not None and raw:
                ms = casualty_mentions(raw, CASUALTY_PATTERNS[field])
                exact = {m.count for m in ms if not m.subject and not m.subtotal}
                if exact <= {existing}:
                    return False
            return conflict

        blocked = unresolved(result, "") or any(unresolved(p, raw) for p, raw in eligible)
        if len(candidates) > 1 or blocked:
            setattr(result, field, None)
            result.review_reasons.append(f"conflicting_{field}")
        elif candidates:
            setattr(result, field, next(iter(candidates)))
        for p, raw in eligible:
            if field in p.evidence:
                result.evidence.setdefault(field, []).extend(p.evidence[field])
                result.evidence.setdefault(f"{field}_body_context", []).append(raw)
    # Do not interpret traffic diversions, police vehicles or treatment as
    # vehicles involved in the crash. Only add body facts in incident clauses.
    for p, raw in zip(parts, paragraphs):
        if re.search(r"điều tiết|phân luồng|chốt chặn|cứu hộ|cứu nạn", raw, re.I):
            continue
        if not p.incident_types and not re.search(r"liên quan đến các phương tiện gồm", raw, re.I):
            continue
        for field in ("vehicles", "incident_types"):
            setattr(result, field, list(dict.fromkeys(getattr(result, field) + getattr(p, field))))
            result.evidence.setdefault(field, []).extend(p.evidence.get(field, []))
    if "multiple_events_in_article" in result.review_reasons:
        result.fatalities = result.injuries = None
        result.province = None
        result.evidence.pop("province", None)
    for field in ("province", "district", "fatalities", "injuries", "vehicles"):
        if getattr(result, field) is not None and getattr(result, field) != []:
            result.review_reasons = [r for r in result.review_reasons if r != f"missing_{field}"]
        elif f"missing_{field}" not in result.review_reasons:
            result.review_reasons.append(f"missing_{field}")
    if result.incident_types:
        result.review_reasons = [
            r for r in result.review_reasons if r != "missing_incident_details"
        ]
    result.review_reasons = list(dict.fromkeys(result.review_reasons))
    result.evidence = {k: list(dict.fromkeys(v)) for k, v in result.evidence.items()}


def resolve_scene_province(
    result: AccidentExtraction, headline: str, lead: str, content: str | None
) -> None:
    """Prefer a single explicit incident location over incidental body mentions."""
    if result.province is not None or "multiple_events_in_article" in result.review_reasons:
        return
    title_location = AccidentExtraction()
    lead_location = AccidentExtraction()
    extract_locations(headline, title_location)
    extract_locations(lead, lead_location)
    head_candidates = {p for p in (title_location.province, lead_location.province) if p}
    if len(head_candidates) > 1:
        return
    preferred = next(iter(head_candidates), None)
    if preferred is None and content:
        for paragraph in article_paragraphs(content):
            if not has_incident_context(paragraph):
                continue
            candidate = AccidentExtraction()
            extract_locations(paragraph, candidate)
            if candidate.province:
                preferred = candidate.province
                break
    if preferred:
        result.province = preferred
        result.evidence.setdefault("province_scene_resolution", []).append(preferred)
        result.review_reasons = [
            reason
            for reason in result.review_reasons
            if reason not in ("missing_province", "conflicting_province", "ambiguous_province")
        ]


def _extract_vietnamese(
    title: str | None, description: str | None = None, content: str | None = None
) -> AccidentExtraction:
    headline, lead = clean_text(title), clean_text(description)
    text = f"{headline}. {lead}"
    result = AccidentExtraction()
    extract_locations(text, result)
    for field, patterns in (("vehicles", VEHICLE_PATTERNS), ("incident_types", INCIDENT_PATTERNS)):
        values, evidence = [], []
        for label, pattern in patterns.items():
            matches = list(re.finditer(r"\b(?:" + pattern + r")\b", text, flags=re.I))
            accepted = []
            for match in matches:
                if field == "incident_types" and is_negated(text, match.start(), match.end()):
                    result.review_reasons.append("negated_incident_mention")
                    continue
                if field == "vehicles":
                    suffix = text[match.end() :]
                    if label == "ô tô" and re.match(VEHICLE_SPECIFIC_PATTERN, suffix, flags=re.I):
                        continue
                    if label in ("xe máy", "xe đạp") and re.match(r"\s+điện\b", suffix, re.I):
                        continue
                accepted.append(match.group())
            if accepted:
                values.append(label)
                evidence.extend(accepted)
        if field == "incident_types" and "tong_duoi" in values:
            values = [v for v in values if v != "va_cham"]
        setattr(result, field, values)
        if evidence:
            result.evidence[field] = evidence
    extract_casualties(headline, lead, result)
    if re.match(r"\s*(?:nếu|giả sử|giả định)\b", headline, re.I) or (
        re.search(NEAR_MISS_PATTERN, headline, re.I) and not lead
    ):
        result.fatalities = result.injuries = None
        result.incident_types = []
        result.review_reasons.append("negation_or_hypothetical_context")
    if re.search(MULTI_EVENT_PATTERN, text, re.I) or re.search(
        r"tin (?:tức )?tai nạn giao thông.*(?:hôm nay|mới nhất)|điểm tin.*tai nạn|^bản tin (?:TNGT|tai nạn)|^(?:toàn cảnh|xem nhanh).*\|",
        headline,
        re.I,
    ):
        result.fatalities = result.injuries = None
        result.province = None
        result.evidence.pop("province", None)
        result.review_reasons.append("multiple_events_in_article")
    if re.match(r"^tai nạn giao thông\s+\d{1,2}[/.\-]\d{1,2}\s*:", headline, re.I):
        result.review_reasons.append("multiple_events_in_article")
        result.fatalities = result.injuries = None
        result.province = result.district = result.ward = None
    if result.injuries is not None and re.search(
        r"(?:ban đầu|trước đó).*bị thương.*(?:sau đó|tử vong|không qua khỏi)", lead, re.I
    ):
        result.injuries = None
        result.review_reasons.append("injury_status_updated")
    if not result.incident_types:
        result.review_reasons.append("missing_incident_details")
    for field in ("province", "district", "fatalities", "injuries"):
        if getattr(result, field) is None:
            result.review_reasons.append(f"missing_{field}")
    if not result.vehicles:
        result.review_reasons.append("missing_vehicles")
    result.review_reasons = list(dict.fromkeys(result.review_reasons))
    if content:
        supplement_body(result, content)
    resolve_scene_province(result, headline, lead, content)
    if "multiple_events_in_article" in result.review_reasons:
        result.province = None
        if "missing_province" not in result.review_reasons:
            result.review_reasons.append("missing_province")
    return result


def extract_accident(
    title: str | None,
    description: str | None = None,
    content: str | None = None,
    *,
    language="vi",
    published_at=None,
    source=None,
) -> AccidentExtraction:
    if language == "en":
        from .english import extract_english
        from .publisher_country import apply_publisher_country

        return apply_publisher_country(
            extract_english(title, description, content, published_at=published_at), source
        )
    if language != "vi":
        return AccidentExtraction(review_reasons=["unsupported_extraction_language"])
    primary = clean_text(title) + ". " + clean_text(description)
    if content:
        paragraphs = article_paragraphs(content)
        if not re.search(r"máy bay|trực thăng", primary, re.I):
            paragraphs = [
                p
                for p in paragraphs
                if not (
                    re.search(r"máy bay|trực thăng", p, re.I)
                    and not re.search(r"\bxe\b|ô\s*tô|ôtô", p, re.I)
                )
            ]
        content = "\n".join(paragraphs)
    result = _extract_vietnamese(title, description, content)
    from .temporal import extract_temporal

    extract_temporal(result, title, description, content, language="vi", published_at=published_at)
    if result.province:
        result.country, result.region = "Vietnam", result.province
        result.evidence["country"] = result.evidence.get("province", [result.province])
        result.evidence["region"] = result.evidence["country"]
    scene = clean_text(title) + ". " + clean_text(description)
    roads = []
    occupied = []
    for match in re.finditer(
        r"\b(?:quốc lộ|tỉnh lộ|đường tỉnh|QL|TL|ĐT|cao tốc|đường|đại lộ|xa lộ)\s*", scene, re.I
    ):
        if any(a <= match.start() < b for a, b in occupied):
            continue
        tail = scene[match.end() : match.end() + 140]
        accepted = []
        for token in re.split(r"\s+", re.split(r"[,;:!?()]", tail, maxsplit=1)[0]):
            ended = token.endswith(".") and token.upper() not in ("TP.", "Q.", "P.")
            token = token.rstrip(".")
            if not token:
                break
            check = token.lstrip("-–—")
            if check and (check[0].isupper() or check[0].isdigit()):
                accepted.append(token)
            elif token in ("-", "–", "—") and accepted:
                accepted.append(token)
            else:
                break
            if ended:
                break
        while accepted and accepted[-1] in ("-", "–", "—"):
            accepted.pop()
        if accepted:
            prefix = match.group().strip()
            roads.append(
                prefix + ("" if prefix.upper() in ("QL", "TL", "ĐT") else " ") + " ".join(accepted)
            )
            occupied.append((match.start(), match.end() + len(" ".join(accepted))))
    if roads and has_incident_context(scene):
        result.road = " / ".join(dict.fromkeys(roads))
        result.evidence["road"] = list(dict.fromkeys(roads))
    result.location_text = (
        ", ".join(v for v in (result.ward, result.district, result.province) if v) or result.road
    )
    if result.location_text:
        result.evidence["location_text"] = [result.location_text]
    countries = {
        "Mỹ": "United States",
        "Thái Lan": "Thailand",
        "Malaysia": "Malaysia",
        "Bulgaria": "Bulgaria",
        "Nigeria": "Nigeria",
        "Pháp": "France",
        "Ai Cập": "Egypt",
        "Brazil": "Brazil",
        "Nga": "Russia",
        "Ấn Độ": "India",
        "Trung Quốc": "China",
        "Anh": "United Kingdom",
        "Australia": "Australia",
        "Úc": "Australia",
    }
    if result.country is None:
        found = []
        for name, country in countries.items():
            if re.search(r"^(?:" + re.escape(name) + r")\s*:", scene) or re.search(
                r"(?:ở|tại|nước)\s+" + re.escape(name) + r"(?=\s*[,;.!?)]|$|\s+[a-zđ])", scene
            ):
                found.append((country, name))
        if len({c for c, _ in found}) == 1:
            result.country = found[0][0]
            result.evidence["country"] = [name for _, name in found]
    if content and re.search(
        r"(?:trong số|trong các)[^.!?]{0,140}(?:cấp cứu|bị thương)[^.!?]{0,100}(?:đã có|có|thêm)\s+(?:"
        + NUMBER_PATTERN
        + r")\s+(?:người|nạn nhân)\s+(?:tử vong|không qua khỏi)",
        clean_text(content),
        re.I,
    ):
        current = AccidentExtraction()
        extract_casualties(clean_text(title), clean_text(description), current)
        result.injuries = current.injuries if current.fatalities is not None else None
        result.review_reasons.append("injury_status_updated")
    if (
        content
        and result.fatalities == 1
        and result.injuries == 1
        and re.search(
            r"cấp cứu[^.!?]{0,140}(?:tử vong|không qua khỏi)|(?:tử vong|không qua khỏi)[^.!?]{0,80}bệnh viện",
            clean_text(content),
            re.I,
        )
    ):
        roles = (
            r"người phụ nữ|cô gái|nữ sinh|nam sinh|nam thanh niên|người đàn ông|người đi bộ|tài xế"
        )
        head_role = re.search(roles, clean_text(title), re.I)
        proofs = result.evidence.get("injuries") or []
        if (
            head_role
            and proofs
            and all(
                head_role.group().casefold() in proof.casefold() and "khác" not in proof.casefold()
                for proof in proofs
            )
        ):
            result.injuries = None
            result.review_reasons.append("injury_status_updated")
    if "multiple_events_in_article" in result.review_reasons:
        result.country = result.region = result.city = result.road = result.location_text = None
        result.province = result.district = result.ward = None
        result.incident_date = result.incident_time_text = None
    from .publisher_country import apply_publisher_country

    apply_publisher_country(result, source)
    return result


def apply_article_location(result: AccidentExtraction, location: ArticleLocation) -> None:
    result.extraction_version = VNEXPRESS_EXTRACT_VERSION
    if "multiple_events_in_article" in result.review_reasons:
        return
    if location.status == "ok" and location.province in PROVINCE_ALIASES:
        result.evidence["province_dateline"] = [location.text or location.province]
        result.evidence["province_dateline_url"] = [location.url] if location.url else []
        if "ambiguous_province" in result.review_reasons or (
            result.province is not None and result.province != location.province
        ):
            result.province = None
            result.review_reasons.append("conflicting_article_province")
            if "missing_province" not in result.review_reasons:
                result.review_reasons.append("missing_province")
        else:
            result.province = location.province
            result.review_reasons = [
                reason for reason in result.review_reasons if reason != "missing_province"
            ]
    elif result.province is None:
        result.review_reasons.append(f"article_location_{location.status}")
    result.review_reasons = list(dict.fromkeys(result.review_reasons))


def extract_frame(
    frame: pl.DataFrame, article_locations: list[ArticleLocation] | None = None
) -> pl.DataFrame:
    if "title" not in frame.columns:
        raise ValueError("Extraction input must contain title")
    if article_locations is not None and len(article_locations) != frame.height:
        raise ValueError("article_locations must have one entry per input row")
    rows = []
    for index, row in enumerate(frame.iter_rows(named=True)):
        if row.get("accident_label") in ("not_accident", "duplicate", "skipped_video"):
            extraction = AccidentExtraction(review_reasons=["upstream_scope_excluded"])
        else:
            extraction = extract_accident(
                row["title"],
                row.get("description"),
                row.get("content"),
                language=row.get("language") or "vi",
                published_at=row.get("pub_date") or row.get("published_at"),
                source=row.get("source")
                if row.get("accident_label") in (None, "accident")
                else None,
            )
        if "content" in row and not clean_text(row.get("content")):
            extraction.review_reasons.append("missing_body")
        if row.get("accident_label") == "uncertain":
            extraction.review_reasons.append("upstream_scope_uncertain")
        if (
            article_locations is not None
            and (row.get("language") or "vi") == "vi"
            and row.get("accident_label") not in ("not_accident", "duplicate", "skipped_video")
        ):
            apply_article_location(extraction, article_locations[index])
            if extraction.province:
                extraction.country, extraction.region = "Vietnam", extraction.province
                extraction.country_method = "article_dateline"
                extraction.review_reasons = [
                    reason
                    for reason in extraction.review_reasons
                    if reason != "country_assumed_from_publisher"
                ]
                extraction.location_text = ", ".join(
                    v for v in (extraction.ward, extraction.district, extraction.province) if v
                )
                proof = (
                    extraction.evidence.get("province_dateline")
                    or extraction.evidence.get("province")
                    or [extraction.province]
                )
                for key in ("country", "region", "location_text"):
                    extraction.evidence[key] = proof
            else:
                extraction.region = None
        result = asdict(extraction)
        result["evidence_json"] = json.dumps(result.pop("evidence"), ensure_ascii=False)
        rows.append(result)
    extracted = pl.DataFrame(rows, schema=EXTRACT_SCHEMA)
    output = frame.with_columns(extracted.get_columns())
    if article_locations is not None:
        metadata = pl.DataFrame(
            [
                {
                    "article_location_text": item.text,
                    "article_location_status": item.status,
                    "article_location_url": item.url,
                }
                for item in article_locations
            ],
            schema=ARTICLE_LOCATION_SCHEMA,
        )
        output = output.with_columns(metadata.get_columns())
    return output


def extract_filtered_files() -> None:
    inputs = {
        source: Path(FILTERED_DATA_DIR, source, "accident.parquet") for source in EXTRACT_SOURCES
    }
    for path in inputs.values():
        if not path.is_file():
            raise FileNotFoundError(f"Missing filtered input: {path}. Run filters first.")
    output_dir = Path(EXTRACT_OUTPUT_DIR)
    output_dir.mkdir(parents=True, exist_ok=True)
    for source, path in inputs.items():
        frame = pl.read_parquet(path)
        locations = fetch_vnexpress_locations(frame) if source == "vnexpress" else None
        result = extract_frame(frame, article_locations=locations)
        with NamedTemporaryFile(dir=output_dir, suffix=".parquet", delete=False) as temporary:
            temporary_path = Path(temporary.name)
        try:
            result.write_parquet(temporary_path)
            temporary_path.replace(output_dir / f"{source}.parquet")
        finally:
            temporary_path.unlink(missing_ok=True)
        if DEBUG:
            print(f"[Extract] source={source}, articles={result.height}")
