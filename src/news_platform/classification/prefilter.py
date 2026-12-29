"""Historical audit helpers only; NOT used by the production filtering flow.

No scope/follow-up/negation exclusion belongs here: those decisions require the
later classifier. A kept article is NOT a confirmed accident. Raw input is kept.
"""

from dataclasses import dataclass
import re
import unicodedata
from urllib.parse import unquote, urlsplit

import polars as pl

from news_platform.preprocessing.article_normalization import clean_text

VERSION = "bilingual-high-recall-v5-no-english-rss-final-negatives"


def fold(value):
    value = clean_text(value).casefold().replace("đ", "d")
    value = value.translate(
        str.maketrans(
            {
                "\u2010": "-",
                "\u2011": "-",
                "\u2012": "-",
                "\u2013": "-",
                "\u2014": "-",
                "\u2212": "-",
            }
        )
    )
    return re.sub(r"[\u0300-\u036f]", "", unicodedata.normalize("NFKD", value))


def pattern(value):
    return re.compile(r"(?<!\w)(?:" + value + r")(?!\w)")


# Accent folding covers unaccented RSS titles without changing stored text.
# English terms cover US/UK/Australian/Indian vocabulary and spelling variants.
SIGNALS = (
    (
        "incident",
        pattern(
            r"tai nan|tngt|gap nan|va cham|va quet|dam nhau|dam lien hoan|"
            r"lat xe|nga xe|te xe|mat lai|mat phanh|dut phanh|no lop|"
            r"crash(?:es|ed|ing)?|collision(?:s)?|accident(?:s)?|wreck(?:s|ed|age)?|"
            r"mishap(?:s)?|smash(?:es|ed|ing)?|t[ -]?bon(?:e|ed)|"
            r"pile[ -]?up(?:s)?|roll[ -]?over(?:s)?|overturn(?:s|ed|ing)?|"
            r"hit[ -]and[ -]run|hit[ -]skip|head[ -]on|rear[ -]end(?:ed)?|"
            r"run over|ran over|run down|knocked down|struck by|sideswip(?:e|ed)|"
            r"plung(?:e|es|ed|ing)|ramm(?:ed|ing)|rams|careen(?:ed|ing|s)?"
        ),
    ),
    (
        "road_user",
        pattern(
            r"xe|oto|o to|mo to|moto|tai xe|nguoi di bo|nguoi di duong|"
            r"container|cabin|ro mooc|may cay|"
            r"car(?:s)?|vehicle(?:s)?|truck(?:s)?|lorry|lorries|bus(?:es)?|coach(?:es)?|"
            r"van(?:s)?|taxi(?:s)?|cab(?:s)?|suv(?:s)?|sedan(?:s)?|pickup(?:s)?|"
            r"motorcycl\w*|motorcyclist(?:s)?|motorbike(?:s)?|motorist(?:s)?|"
            r"bike(?:s)?|biker(?:s)?|pillion(?:s)?|two[ -]wheeler(?:s)?|three[ -]wheeler(?:s)?|"
            r"matatu(?:s)?|boda[ -]boda(?:s)?|okada(?:s)?|dumper(?:s)?|street sweeper(?:s)?|"
            r"scooter(?:s)?|moped(?:s)?|bicycl\w*|cyclist(?:s)?|pedestrian(?:s)?|"
            r"driver(?:s)?|rider(?:s)?|rickshaw(?:s)?|tuk[ -]?tuk(?:s)?|"
            r"auto[ -]?rickshaw(?:s)?|tractor(?:s)?|trailer(?:s)?|minibus(?:es)?|"
            r"ambulance(?:s)?|fire[ -]?(?:engine|truck)(?:s)?|ute(?:s)?|hgv(?:s)?|lgv(?:s)?|"
            r"passenger(?:s)?|commuter(?:s)?"
        ),
    ),
    (
        "road_context",
        pattern(
            r"giao thong|cao toc|quoc lo|tinh lo|duong bo|tren duong|ven duong|"
            r"via he|giao lo|nga tu|nga ba|duong ngang|"
            r"road(?:s|way|ways)?|highway(?:s)?|freeway(?:s)?|motorway(?:s)?|"
            r"expressway(?:s)?|intersection(?:s)?|junction(?:s)?|crosswalk(?:s)?|"
            r"carriageway(?:s)?|traffic|turnpike(?:s)?|interstate(?:s)?|"
            r"[aim]-?\d{1,4}|nh-?\d{1,4}"
        ),
    ),
    (
        "harm_or_rescue",
        pattern(
            r"tu vong|thiet mang|thuong vong|bi thuong|nguy kich|chet|"
            r"mac ket|bien dang|bep dum|nat dau|cuon vao gam|hat vang|vui lap|"
            r"chay rui|boc chay|cuu ho|cuu nan|"
            r"kill(?:s|ed|ing)?|dead|death(?:s)?|die(?:s|d)?|dying|fatal(?:ly|ity|ities)?|"
            r"injur(?:y|ies|ed|ing)|hurt|wounded|hospitali[sz](?:ed|ation)|"
            r"life[ -]threatening|critically|airlifted|"
            r"casualt(?:y|ies)|trapped|ejected|extricat\w*|rescu\w*|"
            r"engulfed|caught fire|burst into flames"
        ),
    ),
)

# Generic RSS leads for police logs and hazard reports can omit the actual road
# incident entirely. Body retrieval/review is required before a scope rejection.
ENGLISH_CONTEXT_BACKSTOP = pattern(
    r"police blotter|calls for service|incident log|dispatch log|public safety (?:log|bulletin)|"
    r"emergency calls|police calls|police log|fire (?:calls|log)|fire department calls|"
    r"flood\w*|heavy rain|downpour\w*|landslide\w*|mudslide\w*|rockfall\w*|"
    r"sinkhole\w*|tree down|fallen tree\w*|black ice|icy|blizzard\w*|storm\w*|"
    r"fire|blaze|smoke|bushfire\w*|wildfire\w*"
)

RSS_GENERIC_LEAD = pattern(
    r"this report contains public information|read (?:the )?(?:full|more|latest)|"
    r"find out more|click (?:here|to)|details to follow|more to follow|"
    r"(?:story|situation) (?:is )?developing|investigations? (?:is |are )?(?:ongoing|underway)|"
    r"^the post .{1,500}(?:appeared first on|first appeared on)"
)


@dataclass(frozen=True)
class Screening:
    keep: bool
    status: str
    reason: str
    evidence: str
    version: str = VERSION


def category_text(value):
    """Read actual RSS category terms, never stringify arbitrary metadata."""
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)):
        return " ".join(category_text(item) for item in value)
    if isinstance(value, dict):
        return category_text(value.get("term"))
    return ""


def screen_article(
    title=None, description=None, content=None, *, language="vi", link=None, categories=None
):
    """Scan all available fields; unknown language/insufficient text fails open.

    Both lexicons run even for a configured language: translated quotations or
    multilingual headlines should not be lost. The language label is not guessed.
    URL evidence uses only the article path, never the publisher's domain.
    """
    if any(
        value is not None and not isinstance(value, str) for value in (title, description, content)
    ):
        return Screening(True, "review", "invalid_text_keep", "Text validation required")
    matches = []
    title_text = ""
    texts = {}
    for field, value in (("title", title), ("description", description), ("content", content)):
        text = fold(value)
        texts[field] = text
        if field == "title":
            title_text = text
        for group, regex in SIGNALS:
            found = regex.search(text)
            if found:
                matches.append((field, group, text[max(0, found.start() - 55) : found.end() + 85]))
    if link:
        try:
            path = fold(unquote(urlsplit(link).path).replace("-", " ").replace("_", " "))
        except (ValueError, TypeError):
            path = ""
        for group, regex in SIGNALS:
            found = regex.search(path)
            if found:
                matches.append(("url", group, path[max(0, found.start() - 55) : found.end() + 85]))
    categories_text = fold(category_text(categories))
    for group, regex in SIGNALS:
        found = regex.search(categories_text)
        if found:
            matches.append(
                (
                    "categories",
                    group,
                    categories_text[max(0, found.start() - 55) : found.end() + 85],
                )
            )
    if matches:
        strong = any(
            group == "incident" and field not in ("url", "categories")
            for field, group, _ in matches
        )
        return Screening(
            True,
            "candidate" if strong else "review",
            "incident_signal" if strong else "weak_signal_keep",
            " | ".join(f"{field}/{group}: {snippet}" for field, group, snippet in matches),
        )
    if language not in ("vi", "en"):
        return Screening(True, "review", "unsupported_language_keep", "")
    if language == "en":
        metadata = title_text + " " + texts["description"] + " " + categories_text
        context = ENGLISH_CONTEXT_BACKSTOP.search(metadata)
        if context:
            return Screening(
                True,
                "review",
                "context_needs_body_or_scope_review",
                metadata[max(0, context.start() - 55) : context.end() + 100],
            )
    if not title_text or len(title_text.split()) < 4:
        return Screening(True, "review", "insufficient_metadata_keep", title_text)
    if not texts["content"] and (not texts["description"] or texts["description"] == title_text):
        return Screening(True, "review", "title_only_needs_body", title_text)
    if language == "en":
        independent_content = (
            len(texts["content"].split()) >= 40 and texts["content"] != texts["description"]
        )
        if not independent_content and (
            len(texts["description"].split()) < 12 or RSS_GENERIC_LEAD.search(texts["description"])
        ):
            return Screening(
                True,
                "review",
                "rss_information_insufficient",
                (title_text + " | " + texts["description"])[:300],
            )
    # For English this is a low-priority queue, not proof of a non-accident.
    return Screening(
        False, "no_signal" if language == "en" else "unrelated", "no_screening_signal", ""
    )


def screening_columns(decisions):
    return [
        pl.Series(
            "prefilter_" + name,
            [getattr(d, name) for d in decisions],
            dtype=pl.Boolean if name == "keep" else pl.String,
        )
        for name in ("keep", "status", "reason", "evidence", "version")
    ]


def screening_from_row(row):
    """Reuse a freshly screened row without scanning long article text twice."""
    return Screening(
        **{
            name: row["prefilter_" + name]
            for name in ("keep", "status", "reason", "evidence", "version")
        }
    )


def classify_screened(
    title=None,
    description=None,
    content=None,
    *,
    language="vi",
    link=None,
    screening=None,
    categories=None,
):
    """Retain unsupported-language and unrecognized incident evidence for review.

    The Vietnamese semantic classifier still owns confirmed scope exclusions.
    All English RSS waits for a scope classifier, never the Vietnamese one.
    No-signal is only a lower review priority and cannot justify a final negative.
    """
    from news_platform.config import Decision
    from .accident import classify_accident

    screening = screening or screen_article(
        title, description, content, language=language, link=link, categories=categories
    )
    if screening.reason == "invalid_text_keep":
        return Decision("uncertain", screening.reason, screening.evidence, VERSION)
    if language != "vi":
        return Decision(
            "uncertain",
            "language_classifier_pending" if screening.keep else "rss_no_signal_scope_unverified",
            screening.evidence,
            VERSION,
        )
    decision = classify_accident(title, description, content)
    if (
        screening.keep
        and decision.reason == "no_specific_traffic_crash_evidence"
        and (
            screening.status == "candidate"
            or "/harm_or_rescue:" in screening.evidence
            or "url/incident:" in screening.evidence
            or screening.reason in ("title_only_needs_body", "insufficient_metadata_keep")
        )
    ):
        return Decision(
            "uncertain",
            "prefilter_needs_body_or_review",
            screening.evidence,
            decision.version + "+" + VERSION,
        )
    return decision


def screen_frame(frame):
    if "title" not in frame.columns:
        raise ValueError("Screening input must contain title")
    decisions = [
        screen_article(
            row.get("title"),
            row.get("description") or row.get("summary"),
            row.get("content") or row.get("body"),
            language=row.get("language", "vi"),
            link=row.get("link") or row.get("url"),
            categories=row.get("categories") or row.get("category") or row.get("tags"),
        )
        for row in frame.iter_rows(named=True)
    ]
    return frame.with_columns(screening_columns(decisions))
