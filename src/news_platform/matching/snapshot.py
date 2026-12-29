"""Per-proposal working copy of the MongoDB matching collections.

There is no second writer or persistent cache. The caller commits the resulting
changes through GoldStore with the revision of the original snapshot.
"""

from bisect import bisect_left, bisect_right, insort
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
from uuid import UUID, uuid5

from news_platform.config import AGGREGATION_VERSION, MATCH_VERSION

from .adapter import fingerprint, json_text
from .aggregation import aggregate_members
from .location import compatible_location, location_fields
from .profile import clean, compare_profiles
from .retrieval import utc_datetime


EVENT_NAMESPACE = UUID("c456c993-f92c-45a2-8b93-6046b1b9d2b8")
ARTICLE_COLUMNS = (
    "article_key source url title description published_at province district ward "
    "vehicles fatalities injuries flags extraction_payload input_fingerprint"
).split()
_JSON_FIELDS = {
    "articles": ("vehicles", "flags", "extraction_payload", "field_timestamps"),
    "events": ("vehicles_involved", "aggregation_evidence", "review_reasons"),
    "links": ("score_details",),
    "reviews": ("reasons", "decision_details", "input_payload"),
}
_DATES = {
    "articles": ("published_at", "ingested_at"),
    "events": (
        "anchor_published_at",
        "first_published_at",
        "last_published_at",
        "time_occurred",
        "created_at",
        "updated_at",
    ),
    "links": ("assigned_at",),
    "reviews": ("created_at",),
}


def _load(name, records):
    result = {}
    identity = "event_id" if name == "events" else "article_key"
    for document in records:
        row = document.copy()
        key = row[identity]
        if row.pop("_id", key) != key or key in result:
            raise ValueError(f"Inconsistent {name} identity: {key}")
        row.pop("revision", None)
        for field in _DATES[name]:
            value = row.get(field)
            if value is not None:
                if isinstance(value, datetime) and value.tzinfo is None:
                    value = value.replace(tzinfo=timezone.utc)
                row[field] = utc_datetime(value)
        for field in _JSON_FIELDS[name]:
            if isinstance(row.get(field), (dict, list)):
                row[field] = json.dumps(row[field], ensure_ascii=False)
        if name == "articles":
            row.setdefault("field_timestamps", None)
        result[key] = row
    return result


class Members(dict):
    """Decode extraction evidence only for articles actually needed by L2."""

    def __init__(self, repo):
        super().__init__()
        self.repo = repo

    def __missing__(self, key):
        article = self.repo.read_articles([key])[key]
        self[key] = article
        return article


class SnapshotRepository:
    def __init__(self, snapshot):
        self.now = datetime.now(timezone.utc)
        self.past_only = True
        self.rows = {name: _load(name, snapshot.get(name, ())) for name in _JSON_FIELDS}
        self.articles = self.rows["articles"]
        self.events = self.rows["events"]
        self.links = self.rows["links"]
        self.reviews = self.rows["reviews"]
        self.reindex()

    def reindex(self):
        """Rebuild both indexes after a group was retracted by the reconciliation step."""
        self.by_event = defaultdict(set)
        for key, link in self.links.items():
            self.by_event[link["event_id"]].add(key)
        self.by_province = defaultdict(list)
        for event_id, event in self.events.items():
            self.by_province[event["province"]].append((event["anchor_published_at"], event_id))
        for entries in self.by_province.values():
            entries.sort()

    def read_articles(self, keys=None):
        decoded = {}
        for key in sorted(self.articles if keys is None else set(keys)):
            if key not in self.articles:
                continue
            row = self.articles[key].copy()
            row["vehicles"] = json.loads(row["vehicles"])
            row["flags"] = json.loads(row["flags"])
            payload = json.loads(row["extraction_payload"])
            body = payload.get("content") or payload.get("body") or ""
            row["text"] = clean(f"{row['title']}. {row['description']} {body}")
            row.update(location_fields({"payload": payload}))
            row["field_timestamps"] = {
                field: utc_datetime(value)
                for field, value in json.loads(row.get("field_timestamps") or "{}").items()
            }
            decoded[key] = row
        return decoded

    def insert_article(self, article):
        key = article["article_key"]
        if not key or key in self.articles:
            raise ValueError(f"Invalid or duplicate article key: {key}")
        row = {column: article.get(column) for column in ARTICLE_COLUMNS}
        row.update(
            vehicles=json_text(article["vehicles"]),
            flags=json_text(article["flags"]),
            extraction_payload=article["payload"],
            field_timestamps=None,
            ingested_at=self.now,
        )
        self.articles[key] = row

    def find_candidates(self, article, config, articles):
        # prepare_article canonicalizes province names. A null province is a
        # real block for foreign articles, refined by the same location rules.
        radius = timedelta(hours=config.followup_radius_hours)
        at = article["published_at"]
        start, end = at - radius, at if self.past_only else at + radius
        index = self.by_province.get(article["province"], ())
        left = bisect_left(index, (start,))
        right = bisect_right(index, end, key=lambda entry: entry[0])
        candidates = []
        for anchor_at, event_id in index[left:right]:
            event = self.events[event_id]
            identity = event["anchor_article_key"]
            anchor = articles[identity]
            if not compatible_location(article, anchor):
                continue
            delta = abs((at - anchor_at).total_seconds()) / 3600
            if delta > config.radius_hours:
                evidence = compare_profiles(article, anchor)
                if not (
                    evidence["same_incident_date"]
                    and evidence["shared_places"]
                    and not evidence["conflicts"]
                ):
                    continue
            members = [
                articles[key]
                for key in sorted(self.by_event[event_id])
                if not self.past_only or start <= self.articles[key]["published_at"] <= end
            ]
            candidates.append(
                dict(
                    event_id=event_id,
                    anchor_published_at=anchor_at,
                    province=event["province"],
                    anchor_article_key=identity,
                    text=anchor["text"],
                    members=members,
                    retrieval_route="publication_window"
                    if delta <= config.radius_hours
                    else "dated_followup",
                    vehicles=sorted({v for member in members for v in member["vehicles"]}),
                )
            )
        return candidates

    def save_assignment(self, article, decision, config_fingerprint, model_fingerprint):
        key = article["article_key"]
        if key not in self.articles or key in self.links or key in self.reviews:
            raise ValueError(f"Invalid or already assigned article: {key}")
        if decision["decision"] == "new_event":
            event_id = str(uuid5(EVENT_NAMESPACE, key))
            if event_id in self.events:
                raise ValueError(f"Repeated event identity: {event_id}")
            stamp, province = article["published_at"], article["province"]
            self.events[event_id] = dict(
                event_id=event_id,
                anchor_article_key=key,
                province=province,
                anchor_published_at=stamp,
                first_published_at=stamp,
                last_published_at=stamp,
                time_occurred=None,
                district=None,
                ward=None,
                location_full=None,
                vehicles_involved="[]",
                total_fatalities=None,
                total_injuries=None,
                article_count=1,
                aggregation_evidence="{}",
                review_reasons="[]",
                aggregation_version=AGGREGATION_VERSION,
                created_at=self.now,
                updated_at=self.now,
            )
            insort(self.by_province[province], (stamp, event_id))
        elif decision["decision"] == "matched" and decision["event_id"] in self.events:
            event_id = decision["event_id"]
        else:
            raise ValueError("Invalid event assignment")
        self.links[key] = dict(
            article_key=key,
            event_id=event_id,
            decision=decision["decision"],
            match_score=decision.get("score"),
            score_details=json_text(decision),
            match_version=MATCH_VERSION,
            config_fingerprint=config_fingerprint,
            model_fingerprint=model_fingerprint,
            assigned_at=self.now,
        )
        self.by_event[event_id].add(key)
        return event_id

    def refresh_event(self, event_id, articles):
        event = self.events[event_id]
        members = [articles[key] for key in sorted(self.by_event[event_id])]
        if not members:
            raise ValueError(f"Event without members: {event_id}")
        old = event["province"]
        summary = aggregate_members(members, fallback_province=old)
        province = summary["province"] or old
        if province != old:
            pair = (event["anchor_published_at"], event_id)
            self.by_province[old].remove(pair)
            insort(self.by_province[province], pair)
        event.update(
            first_published_at=summary["first_published_at"] or event["first_published_at"],
            last_published_at=summary["last_published_at"] or event["last_published_at"],
            province=province,
            district=summary["district"],
            ward=summary["ward"],
            location_full=summary["location_full"],
            vehicles_involved=json_text(summary["vehicles"]),
            total_fatalities=summary["fatalities"],
            total_injuries=summary["injuries"],
            article_count=len(members),
            aggregation_evidence=json_text(summary["evidence"]),
            review_reasons=json_text(summary["reasons"]),
            aggregation_version=AGGREGATION_VERSION,
            updated_at=self.now,
        )

    def save_review(self, article, decision):
        key = article["article_key"]
        if key not in self.articles or key in self.links:
            raise ValueError(f"Invalid review key: {key}")
        review_id = fingerprint(
            dict(
                key=key,
                input=article["input_fingerprint"],
                reasons=decision["reasons"],
                version=MATCH_VERSION,
            )
        )
        self.reviews[key] = dict(
            review_id=review_id,
            article_key=key,
            source_reference=article["reference"],
            input_fingerprint=article["input_fingerprint"],
            reasons=json_text(decision["reasons"]),
            decision_details=json_text(decision),
            input_payload=article["payload"],
            match_version=MATCH_VERSION,
            status="pending",
            created_at=self.now,
        )

    def counts(self):
        return dict(
            articles=len(self.articles),
            accident_events=len(self.events),
            event_articles=len(self.links),
            match_reviews=len(self.reviews),
            unassigned_articles=len(self.articles.keys() - self.links.keys()),
            pending_reviews=sum(row["status"] == "pending" for row in self.reviews.values()),
        )
