"""Primary keys for MongoDB Gold collections."""

GOLD = ("events", "articles", "links", "reviews")


def key(name):
    return "event_id" if name == "events" else "article_key"
