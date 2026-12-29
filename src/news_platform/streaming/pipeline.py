from bs4 import BeautifulSoup
import polars as pl

from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article, json_text
from news_platform.matching.service import MatchingService
from news_platform.matching.similarity import TextModel
from news_platform.extraction.accident import extract_frame
from news_platform.extraction.vnexpress import fetch_vnexpress_locations
from news_platform.classification.classifier import classify_article
from news_platform.preprocessing.rss_generic import parse_rss_date
from news_platform.preprocessing.article_normalization import clean_text as normalized_text
from news_platform.config.article_sources import source_language


def clean_text(text):
    return normalized_text(text)


def clean_article(row):
    row = dict(row)
    row["title"] = clean_text(row["title"])
    description = row["description"]
    if row["source"] == "vietnamplus":
        # Match Silver preprocessing: the paragraph is the lead; surrounding
        # anchors are image/related stories and can introduce unrelated places.
        paragraph = BeautifulSoup(description, "html.parser").find("p")
        if paragraph is not None:
            description = str(paragraph)
    row["description"] = clean_text(description)
    if not row["title"]:
        raise ValueError("empty title after cleaning")
    date = parse_rss_date(row["pub_date"])
    if date is None:
        raise ValueError("invalid RSS publication date")
    row["pub_date"] = date
    row["language"] = source_language(row["source"])
    return row


class ArticleProcessor:
    def __init__(self, repo, config=None):
        self.repo = repo
        self.config = config or MatchConfig(radius_hours=24)
        self.matching = MatchingService(self.config, past_only=True)
        self.config_id = self.matching.config_id

    def process(self, row):
        repo, key = self.repo, row["article_key"]
        prior = repo.connection.execute(
            "SELECT status,event_id FROM stream_receipts WHERE article_key=?", [key]
        ).fetchone()
        if prior:
            return {"status": "already_processed", "event_id": prior[1]}
        raw = json_text(row)
        cleaned = clean_article(row)
        label = classify_article(
            cleaned["title"],
            cleaned["description"],
            cleaned.get("content"),
            language=cleaned["language"],
            link=cleaned.get("link"),
        )
        article = None
        if label.label == "accident":
            # Keep Bronze metadata in the receipt; extraction needs only scalar fields.
            frame = pl.DataFrame(
                [
                    {
                        k: cleaned[k]
                        for k in (
                            "source",
                            "article_key",
                            "normalized_url",
                            "link",
                            "title",
                            "description",
                            "pub_date",
                        )
                    }
                    | {"content": cleaned.get("content") or "", "language": cleaned["language"]}
                ]
            )
            locations = fetch_vnexpress_locations(frame) if row["source"] == "vnexpress" else None
            article = prepare_article(
                extract_frame(frame, locations).row(0, named=True), reference="redis"
            )
        repo.connection.execute("BEGIN TRANSACTION")
        try:
            event_id = None
            status = label.label
            if article:
                stored = repo.read_articles()
                repo.insert_article(article)
                stored[key] = article
                model = TextModel(
                    [a["text"] for a in stored.values()],
                    semantic_model=self.config.semantic_model,
                    cache_dir=self.config.semantic_cache_dir,
                )
                decision = self.matching.decide(article, repo, stored, model)
                status = decision["decision"]
                if status == "needs_review":
                    repo.save_review(article, decision)
                else:
                    event_id = repo.save_assignment(
                        article, decision, self.config_id, model.fingerprint
                    )
                    repo.refresh_event(event_id, stored)
            repo.connection.execute(
                "INSERT INTO stream_receipts (article_key,status,raw_payload,event_id) VALUES (?,?,?,?)",
                [key, status, raw, event_id],
            )
            repo.connection.execute("COMMIT")
        except BaseException:
            repo.connection.execute("ROLLBACK")
            raise
        return {"status": status, "event_id": event_id}
