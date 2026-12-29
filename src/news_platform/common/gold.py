"""Windowed event updates shared by the two A2 paths."""

import json
import re
from functools import lru_cache
from uuid import uuid4

import duckdb
import polars as pl

from news_platform.batch.repository import CanonicalRepository
from news_platform.config import MatchConfig
from news_platform.matching.adapter import prepare_article
from .metrics import stage
from news_platform.matching.repository import DDL
from news_platform.matching.service import MatchingService
from news_platform.matching.similarity import TextModel
from news_platform.streaming.repository import ProvisionalRepository


class Members(dict):
    """Fetch only the members of events selected by the time/location query."""

    def __init__(self, repo):
        super().__init__()
        self.repo = repo

    def __missing__(self, key):
        article = self.repo.read_articles([key])[key]
        self[key] = article
        return article


class Selection:
    def __init__(self, rows):
        self.rows = rows

    def find_candidates(self, *_):
        return self.rows


def provisional_peers(path, keys, hours):
    """Bridge different canonical/provisional anchors only through a confirmed shared article."""
    peers = {}
    with duckdb.connect(str(path), read_only=True) as db:
        rows = db.execute(
            """SELECT x.article_key, y.article_key
            FROM provisional_event_articles x JOIN provisional_event_articles y USING(event_id)
            JOIN provisional_articles a ON x.article_key=a.article_key
            JOIN provisional_articles b ON y.article_key=b.article_key
            WHERE x.article_key IN (SELECT unnest(?)) AND y.article_key<>x.article_key
            AND b.published_at BETWEEN a.published_at - ? * INTERVAL '1 hour' AND a.published_at""",
            [list(keys), hours],
        ).fetchall()
        for key, peer in rows:
            peers.setdefault(key, []).append(peer)
    return peers


@lru_cache(maxsize=32)
def text_model(corpus, semantic_model, cache_dir):
    # Same exact texts, encoder and model path only. Never expand the TF-IDF corpus.
    return TextModel(corpus, semantic_model=semantic_model, cache_dir=cache_dir)


def reconcile_decision(decision, shared_events):
    """An overlapping article is a hint, never an override of MatchingService."""
    if not shared_events or decision["decision"] == "needs_review":
        return decision
    if decision["decision"] == "matched" and shared_events == {decision["event_id"]}:
        return decision
    return dict(
        decision,
        decision="needs_review",
        event_id=None,
        reasons=[*decision["reasons"], "unconfirmed_shared_event"],
        shared_events=sorted(shared_events),
    )


def match(repo, incoming, hours, settings, peers):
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
        candidates = [] if article["reasons"] else repo.find_candidates(article, config, members)
        texts = [m["text"] for c in candidates for m in c["members"]]
        if texts:
            texts.append(article["text"])
        with stage("text_model", 1):
            model = text_model(
                tuple(sorted(set(texts))), config.semantic_model, config.semantic_cache_dir
            )
        decision = service.decide(article, Selection(candidates), members, model)
        shared = peers.get(article["article_key"])
        if shared:
            links = repo.connection.execute(
                "SELECT DISTINCT event_id FROM event_articles WHERE article_key IN (SELECT unnest(?))",
                [shared],
            ).fetchall()
            decision = reconcile_decision(decision, {row[0] for row in links})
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


def apply_gold(
    path,
    frame,
    hours,
    settings,
    *,
    provisional=False,
    reconcile=False,
    overlay=False,
    revisit=False,
):
    repo = (ProvisionalRepository if provisional else CanonicalRepository)(path)
    db = repo.connection
    try:
        # Fresh A2 stores only. DuckDB immediate FK checks prevent replacing a
        # linked group atomically. Keep PK/unique checks and verify links at commit.
        db.execute(re.sub(r" REFERENCES \w+\(\w+\)", "", DDL))
        db.execute("CREATE TABLE IF NOT EXISTS a2_content(token VARCHAR)")
        db.execute("BEGIN")
        try:
            selected = frame.filter(
                (pl.col("accident_label") == "accident") & ~pl.col("is_duplicate")
            )
            incoming = {
                r["article_key"]: prepare_article(r, r["article_key"])
                for r in selected.iter_rows(named=True)
            }
            keys = frame["article_key"].to_list()
            old = db.execute(
                "SELECT article_key,input_fingerprint FROM articles "
                "WHERE article_key IN (SELECT unnest(?))",
                [keys],
            ).fetchall()
            # Only re-evaluate unchanged articles if an earlier candidate
            # was added/changed in their search area, or a late day changed.
            same = {
                k
                for k, digest in old
                if k in incoming and incoming[k]["input_fingerprint"] == digest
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
            changed = [key for key, _ in old if key not in same or key in incoming]
            if changed:
                # Keep historical anchors and links outside the update. Only a
                # removed anchor requires re-evaluating the surviving members.
                db.execute(
                    """CREATE TEMP TABLE affected AS
                    SELECT DISTINCT event_id, anchor_article_key IN (SELECT unnest(?)) AS reanchor
                    FROM event_articles JOIN accident_events USING(event_id)
                    WHERE article_key IN (SELECT unnest(?))""",
                    [changed, changed],
                )
                group = db.execute("""SELECT article_key, extraction_payload FROM articles
                    JOIN event_articles USING(article_key) JOIN affected USING(event_id) WHERE reanchor""").fetchall()
                replaced = set(changed)
                for key, payload in group:
                    if key not in replaced:
                        incoming[key] = prepare_article(json.loads(payload), key)
                replaced.update(key for key, _ in group)
                for table in ("event_articles", "match_reviews", "articles"):
                    db.execute(
                        f"DELETE FROM {table} WHERE article_key IN (SELECT unnest(?))",
                        [list(replaced)],
                    )
                db.execute(
                    "DELETE FROM accident_events WHERE event_id IN (SELECT event_id FROM affected WHERE reanchor)"
                )
                survivors = Members(repo)
                for (event_id,) in db.execute(
                    "SELECT event_id FROM affected WHERE NOT reanchor"
                ).fetchall():
                    with stage("aggregation", 1):
                        repo.refresh_event(event_id, survivors)
            peers = (
                provisional_peers(settings["stream"], incoming, hours)
                if overlay and incoming
                else {}
            )
            with stage("matching", len(incoming)):
                match(repo, incoming.values(), hours, settings, peers)
            if changed or incoming:
                db.execute("DELETE FROM a2_content")
                db.execute("INSERT INTO a2_content VALUES (?)", [uuid4().hex])
            counts = repo.counts()
            if (
                counts["articles"] != counts["event_articles"] + counts["pending_reviews"]
                or db.execute("""SELECT 1 FROM event_articles l LEFT JOIN articles a USING(article_key)
                        LEFT JOIN accident_events e USING(event_id)
                        WHERE a.article_key IS NULL OR e.event_id IS NULL LIMIT 1""").fetchone()
            ):
                raise RuntimeError("Inconsistent A2 article assignments")
            db.execute("COMMIT")
            return counts
        except BaseException:
            db.execute("ROLLBACK")
            raise
    finally:
        repo.close()
