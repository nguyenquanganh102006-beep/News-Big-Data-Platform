"""Conservative factual guards, separate from topical cosine similarity."""

import re
from sklearn.feature_extraction.text import ENGLISH_STOP_WORDS


def content_key(text):
    words = dict(
        zip(
            (
                "one",
                "two",
                "three",
                "four",
                "five",
                "six",
                "seven",
                "eight",
                "nine",
                "ten",
                "eleven",
                "twelve",
            ),
            range(1, 13),
        )
    )
    text = re.sub(r"\b(?:" + "|".join(words) + r")\b", lambda m: str(words[m.group()]), text)
    return tuple(re.findall(r"\w+", text))


def title_guard(title):
    text = title.casefold()
    formats = frozenset(
        re.findall(
            r"\b(?:transcript|supplemental|correction|recap|live blog|đính chính|bổ sung|trực tiếp)\b",
            text,
        )
    )
    masculine = bool(
        re.search(r"\b(?:man|men|male|boy|boys|người đàn ông|nam sinh|bé trai)\b", text)
    )
    feminine = bool(
        re.search(r"\b(?:woman|women|female|girl|girls|người phụ nữ|nữ sinh|bé gái)\b", text)
    )
    quotes = frozenset(v.casefold() for v in re.findall(r'["“]([^"”]{3,100})["”]', title))
    return formats, (masculine, feminine), quotes


def description_tokens(text):
    return frozenset(re.findall(r"\b\w+\b", text)) - ENGLISH_STOP_WORDS


def description_adds_information(left, right):
    """A long shared introduction is not proof that new sentences are copies."""
    a, b = (description_tokens(v) if isinstance(v, str) else v for v in (left, right))
    return len(a - b) > 4 or len(b - a) > 4


def casualty_facts(text, language):
    """Bind numbers to outcomes: 2 dead/3 hurt differs from 3 dead/2 hurt.

    Called lazily only for cosine-eligible pairs, reusing extraction vocabulary.
    This guard never labels an article as an accident or creates event facts.
    """
    values = []
    if language in (None, "", "en"):
        from news_platform.extraction.english import casualty_mentions

        for field in ("fatalities", "injuries"):
            values.append(
                (field, frozenset((m.value, m.approximate) for m in casualty_mentions(text, field)))
            )
    if language in (None, "", "vi"):
        from news_platform.extraction.accident import casualty_mentions
        from news_platform.config.extractors import CASUALTY_PATTERNS

        for field, pattern in CASUALTY_PATTERNS.items():
            values.append(
                (field, frozenset((m.count, False) for m in casualty_mentions(text, pattern)))
            )
    return tuple(values)
