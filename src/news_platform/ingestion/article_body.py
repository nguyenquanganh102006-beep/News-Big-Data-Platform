"""Verified main-article extraction for configured Vietnamese/English sources."""

from difflib import SequenceMatcher
import json
import re
import unicodedata
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
from trafilatura import extract
from news_platform.classification.body_fetch import BODY_SELECTORS
from news_platform.preprocessing.article_normalization import clean_text
from news_platform.preprocessing.utils import dedup_normalize_article_url

VERSION = "bilingual-main-body-v2"
REMOVE = "script,style,nav,aside,footer,form,.related,.related-news,.box-related,.related-content,.recirculation,.recommendations,.advertisement,.ads,.social,.comments,.newsletter"


def title_score(left, right):
    def normalize(value):
        value = unicodedata.normalize("NFKD", clean_text(value).casefold())
        value = "".join(c for c in value if not unicodedata.combining(c))
        return " ".join(re.findall(r"\w+", value))

    a, b = normalize(left), normalize(right)
    if not a or not b:
        return 0.0
    aa, bb = set(a.split()), set(b.split())
    overlap = len(aa & bb) / max(1, min(len(aa), len(bb)))
    return max(SequenceMatcher(None, a, b).ratio(), overlap if len(aa & bb) >= 3 else 0.0)


def same_article(left, right):
    left = dedup_normalize_article_url(left) or left
    right = dedup_normalize_article_url(right) or right
    a, b = urlsplit(left), urlsplit(right)
    return ((a.hostname or "").removeprefix("www."), (a.path or "/").rstrip("/"), a.query) == (
        (b.hostname or "").removeprefix("www."),
        (b.path or "/").rstrip("/"),
        b.query,
    )


def parse_body(html, *, source, url, expected_title):
    soup = BeautifulSoup(html, "lxml")
    headings = [node.get_text(" ", strip=True) for node in soup.select("h1")[:4]]
    primary = [value for value in headings if title_score(expected_title, value) >= 0.5]
    headings += [
        node.get("content", "")
        for node in soup.select('meta[property="og:title"],meta[name="twitter:title"]')
    ]
    if soup.title:
        headings.append(soup.title.get_text(" ", strip=True))
    heading = max(
        primary or headings, key=lambda value: title_score(expected_title, value), default=""
    )
    score = title_score(expected_title, heading)
    result = dict(
        status="body_missing",
        content="",
        page_title=heading,
        title_similarity=score,
        parser_version=VERSION,
    )
    if score < 0.5:
        return dict(result, status="headline_mismatch")
    canonical = soup.select_one('link[rel="canonical"]')
    canonical_url = canonical.get("href", "") if canonical else ""
    canonical_mismatch = False
    slug_alias = False
    if canonical and canonical.get("href", "").startswith(("http://", "https://")):
        canonical_mismatch = not same_article(canonical_url, url)
        a, b = urlsplit(canonical_url), urlsplit(url)
        tail = a.path.rstrip("/").rsplit("/", 1)[-1]
        slug_alias = (
            (a.hostname or "").removeprefix("www.") == (b.hostname or "").removeprefix("www.")
            and len(tail) > 15
            and tail == b.path.rstrip("/").rsplit("/", 1)[-1]
        )
        if canonical_mismatch:
            result["canonical_url"] = canonical_url
    description = soup.select_one('meta[property="og:description"],meta[name="description"]')
    result["page_description"] = clean_text(description.get("content", "")) if description else ""
    published = soup.select_one(
        'meta[property="article:published_time"],meta[name="datePublished"],meta[name="pubdate"]'
    )
    result["published_at"] = published.get("content") if published else None

    def finish(body, method):
        short_notice = any(
            value in body.casefold()
            for value in (
                "subscribe to continue",
                "subscribe to read",
                "sign in to continue",
                "already a subscriber",
            )
        )
        status = "partial_body" if result.get("restricted") or short_notice else "ok"
        return dict(result, status=status, content=body, method=method)

    visible = soup.get_text(" ", strip=True)[:3000].casefold()
    if any(
        value in heading.casefold() or value in visible[:500]
        for value in (
            "verify you are human",
            "access denied",
            "just a moment",
            "checking your browser",
        )
    ):
        return dict(result, status="access_restricted")

    def structured(value):
        if isinstance(value, list):
            for child in value:
                found = structured(child)
                if found:
                    return found
        if isinstance(value, dict):
            reference = value.get("mainEntityOfPage") or value.get("url")
            if isinstance(reference, dict):
                reference = reference.get("@id") or reference.get("url")
            own_title = value.get("headline") or value.get("name")
            body = value.get("articleBody")
            types = value.get("@type", [])
            types = types if isinstance(types, list) else [types]
            if (
                "VideoObject" in types
                and own_title
                and title_score(expected_title, own_title) >= 0.7
            ):
                result["video_page"] = True
                transcript = value.get("transcript")
                if isinstance(transcript, str) and len(transcript.split()) >= 25:
                    body = transcript
                    result["public_transcript"] = True
            if isinstance(body, str) and len(body.strip()) >= 150:
                if (
                    isinstance(reference, str)
                    and reference.startswith(("https://", "http://"))
                    and not same_article(reference, url)
                ):
                    linked_primary = (
                        canonical_url
                        and same_article(reference, canonical_url)
                        and score >= 0.85
                        and own_title
                        and title_score(expected_title, own_title) >= 0.85
                        and len(expected_title.split()) >= 5
                    )
                    if not (
                        linked_primary or slug_alias and same_article(reference, canonical_url)
                    ):
                        return None
                    result["canonical_alias_verified"] = True
                if own_title and title_score(heading, own_title) < 0.5:
                    return None
                if value.get("datePublished"):
                    result["published_at"] = value["datePublished"]
                if value.get("isAccessibleForFree") in (False, "false", "False"):
                    result["restricted"] = True
                return clean_text(body, paragraphs=True)
            for key in ("@graph", "mainEntity"):
                found = structured(value.get(key))
                if found:
                    return found
        return None

    for tag in soup.select('script[type="application/ld+json"]'):
        try:
            body = structured(json.loads(tag.string or tag.get_text()))
        except (ValueError, TypeError):
            continue
        if body and len(body) >= 150:
            return finish(
                body, "jsonld_transcript" if result.get("public_transcript") else "jsonld"
            )
    if canonical_mismatch and not slug_alias:
        return dict(result, status="canonical_mismatch")
    # Remove recirculation before either container parsing or the generic extractor.
    for node in soup.select(REMOVE):
        node.decompose()
    selectors = (
        *BODY_SELECTORS.get(source, ()),
        '[itemprop="articleBody"]',
        ".article-body",
        ".article__body",
        ".entry-content",
        ".story-body",
        ".story__body",
        ".article-content",
        ".content-body",
        ".article__content",
        ".story-details",
        ".story-content",
        "article",
    )
    for selector in dict.fromkeys(selectors):
        for node in soup.select(selector):
            paragraphs = [
                p.get_text(" ", strip=True) for p in node.select("p") if p.get_text(strip=True)
            ]
            body = "\n".join(paragraphs)
            if len(body) >= 150:
                return finish(body, "article_container")
    if result.get("video_page"):
        for node in soup.select('[itemprop="transcript"],.video-transcript,.transcript'):
            body = node.get_text(" ", strip=True)
            if len(body) >= 150:
                return finish(body, "public_transcript")
        return dict(result, status="video_without_body")
    body = extract(
        str(soup),
        url=url,
        favor_precision=True,
        include_comments=False,
        include_tables=True,
        include_links=False,
        deduplicate=False,
    )
    if body and len(body) >= 150:
        return finish(body, "trafilatura")
    return result
