"""Apply L2 changes to one isolated MongoDB snapshot before committing."""

import json
from functools import lru_cache

import polars as pl

from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article
from news_platform.matching.snapshot import Members
from news_platform.matching.service import MatchingService
from news_platform.matching.similarity import TextModel
from .metrics import stage
from .telemetry import stage as timed


class Selection:
    def __init__(self, rows):
        self.rows = rows

    def find_candidates(self, *_):
        return self.rows


@lru_cache(maxsize=32)
def text_model(corpus, semantic_model, cache_dir):
    # Same exact texts, encoder and model path only. Never expand the TF-IDF corpus.
    return TextModel(corpus, semantic_model=semantic_model, cache_dir=cache_dir)


def match(repo, incoming, hours, settings):
    config = MatchConfig(
        radius_hours=hours,
        followup_radius_hours=hours,
        **({"semantic_model": settings["semantic_model"]} if "semantic_model" in settings else {}),
    )
    service = MatchingService(config, past_only=True)
    repo.past_only = True
    members = Members(repo)
    touched = set()
    for article in sorted(incoming, key=lambda a: (a["published_at"], a["article_key"])):
        with stage("gold_write"):
            repo.insert_article(article)
        members[article["article_key"]] = article
        with timed("candidate_retrieval") as metrics:
            candidates = (
                [] if article["reasons"] else repo.find_candidates(article, config, members)
            )
            metrics["candidates"] = len(candidates)
        texts = [m["text"] for c in candidates for m in c["members"]]
        if texts:
            texts.append(article["text"])
        with stage("text_model", 1):
            model = text_model(
                tuple(sorted(set(texts))), config.semantic_model, config.semantic_cache_dir
            )
        with timed("candidate_scoring"):
            decision = service.decide(article, Selection(candidates), members, model)
        with stage("gold_write"):
            if decision["decision"] == "needs_review":
                repo.save_review(article, decision)
            else:
                touched.add(
                    repo.save_assignment(article, decision, service.config_id, model.fingerprint)
                )
    with stage("aggregation", len(touched)):
        for event_id in touched:
            repo.refresh_event(event_id, members)


def apply_snapshot(repo, frame, hours, settings, *, reconcile=False, revisit=False):
    selected = frame.filter((pl.col("accident_label") == "accident") & ~pl.col("is_duplicate"))
    incoming = {
        r["article_key"]: prepare_article(r, r["article_key"])
        for r in selected.iter_rows(named=True)
    }
    old = set(frame["article_key"].to_list()) & repo.articles.keys()
    same = {
        k
        for k in old
        if k in incoming
        and incoming[k]["input_fingerprint"] == repo.articles[k]["input_fingerprint"]
    }
    earliest = {}
    if reconcile:
        for key in incoming.keys() - same:
            item = incoming[key]
            place, stamp = item["province"], item["published_at"]
            earliest[place] = min(stamp, earliest.get(place, stamp))
    for key in same:
        article = incoming[key]
        stamp = earliest.get(article["province"])
        if not revisit and (stamp is None or stamp > article["published_at"]):
            del incoming[key]

    changed = (old - same) | (old & incoming.keys())
    if changed:
        affected = {repo.links[k]["event_id"] for k in changed if k in repo.links}
        reanchor = {e for e in affected if repo.events[e]["anchor_article_key"] in changed}
        # Recompute surviving members only when their old anchor is replaced.
        for key, link in repo.links.items():
            if link["event_id"] in reanchor and key not in changed:
                incoming[key] = prepare_article(
                    json.loads(repo.articles[key]["extraction_payload"]), key
                )
                changed.add(key)
        for key in changed:
            repo.links.pop(key, None)
            repo.reviews.pop(key, None)
            del repo.articles[key]
        for event in reanchor:
            del repo.events[event]
        repo.reindex()
        survivors = Members(repo)
        for event in sorted(affected - reanchor):
            with stage("aggregation", 1):
                repo.refresh_event(event, survivors)
    with stage("matching", len(incoming)):
        match(repo, incoming.values(), hours, settings)
    if (
        repo.articles.keys() != repo.links.keys() | repo.reviews.keys()
        or repo.links.keys() & repo.reviews.keys()
        or any(row["event_id"] not in repo.events for row in repo.links.values())
    ):
        raise RuntimeError("Inconsistent article assignments")
