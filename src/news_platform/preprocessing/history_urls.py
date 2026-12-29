"""Reject resource/enclosure URLs at the historical article boundary."""

import re
from urllib.parse import urlsplit
from .utils import dedup_normalize_article_url


def invalid_history_url(url, domain=None):
    normalized = dedup_normalize_article_url(url)
    if normalized is None:
        return "invalid_article_url"
    parts = urlsplit(normalized)
    if (parts.hostname or "").removeprefix("www.") == "timesofindia.indiatimes.com" and re.search(
        r"/photo/\d+\.cms$", parts.path
    ):
        return "non_article_resource"
    if domain and (parts.hostname or "").lower().removeprefix(
        "www."
    ) != domain.lower().removeprefix("www."):
        return "cross_publisher_resource"
    if re.search(
        r"\.(?:jpe?g|jfif|avif|bmp|tiff?|heic|png|gif|webp|svg|ico|mp[34]|webm|mov|pdf|css|js|xml|gz|rss)(?:$|/)",
        parts.path,
        re.I,
    ):
        return "non_article_resource"
    if not parts.path.strip("/") and not parts.query:
        return "publisher_homepage"
    return None
