"""Pick a stable public article link from each event's actual members."""

from urllib.parse import urlsplit


def representative_urls(anchors, memberships, articles):
    urls = {}
    for key, value in articles:
        if not isinstance(value, str):
            continue
        url = value.strip()
        try:
            parts = urlsplit(url)
            if (
                parts.scheme in ("https", "http")
                and parts.hostname
                and parts.hostname != "simulation.invalid"
                and not any(c.isspace() for c in url)
            ):
                urls[key] = url
        except ValueError:
            continue
    chosen = {}
    for event, key in memberships:
        if event in anchors and key in urls:
            rank = (str(key) != str(anchors[event]), str(key))
            if event not in chosen or rank < chosen[event][0]:
                chosen[event] = rank, urls[key]
    return {event: pair[1] for event, pair in chosen.items()}
