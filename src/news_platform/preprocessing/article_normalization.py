"""Shared text cleanup and configured language labels. No per-article detection."""

import html
import re
import unicodedata
from bs4 import BeautifulSoup

VERSION = "source-language-normalization-v1"
SUPPORTED_LANGUAGES = frozenset(("vi", "en"))
_HTML = re.compile(r"<(?:/?[A-Za-z][^>]*|!--)")


def clean_text(value, *, paragraphs=False):
    """Keep accents, punctuation and numbers; discard markup and navigation."""
    if value is None:
        return ""
    if not isinstance(value, str):
        raise TypeError("Article text must be a string or null")
    text = unicodedata.normalize("NFC", html.unescape(value))
    if _HTML.search(text):
        soup = BeautifulSoup(text, "html.parser")
        for node in soup.select(
            "script,style,nav,aside,footer,form,svg,noscript,template,.related,.related-news,.advertisement,.ads"
        ):
            node.decompose()
        if paragraphs:
            for node in soup.find_all(
                ["p", "div", "section", "article", "br", "li", "h1", "h2", "h3"]
            ):
                node.insert_before("\n")
                node.insert_after("\n")
            text = soup.get_text(" ", strip=False)
        else:
            text = soup.get_text(" ", strip=True)
    text = re.sub(r"[\u200b-\u200f\u2060\ufeff]", "", text)
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]", "", text)
    if paragraphs:
        return "\n".join(
            re.sub(r"\s+", " ", line).strip() for line in text.splitlines() if line.strip()
        )
    return re.sub(r"\s+", " ", text).strip()


def configured_language(value):
    if value not in SUPPORTED_LANGUAGES:
        raise ValueError("Source language must be configured as vi or en")
    return value


def normalize_text_fields(value, *, language):
    """Set the language from trusted source/feed configuration, not the article."""
    row = dict(value)
    row["title"] = clean_text(row.get("title"))
    row["description"] = clean_text(
        row.get("description") if row.get("description") is not None else row.get("summary")
    )
    row["content"] = clean_text(
        row.get("content") if row.get("content") is not None else row.get("body"), paragraphs=True
    )
    row["language"] = configured_language(language)
    return row
