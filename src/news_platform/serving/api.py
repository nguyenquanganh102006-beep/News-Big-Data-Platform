"""Read-only MongoDB Gold detail API with revision-pinned pagination."""

import argparse
import base64
from datetime import date, datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
from urllib.parse import parse_qsl, unquote, urlsplit

from pymongo import MongoClient

from news_platform.common.telemetry import stage


EVENT = (
    "event_id anchor_article_key anchor_published_at first_published_at last_published_at "
    "time_occurred incident_date country country_method region province district city ward road "
    "location_full vehicles_involved total_fatalities total_injuries article_count languages "
    "review_reasons aggregation_version revision"
)
ARTICLE = (
    "article_key source language title published_at url country region province district city "
    "ward road incident_date vehicles fatalities injuries revision"
)
CATALOG = (
    "article_key source language title published_at normalized_url accident_label duplicate_status "
    "is_duplicate duplicate_of_article_key late_arrival revision"
)
LINK = "article_key event_id decision match_score match_version assigned_at revision"
REVIEW = "article_key review_id status reasons match_version created_at revision"
PROVENANCE = (
    "article_key source normalized_url published_at collected_at system_created_at "
    "bronze_reference silver_manifest feature_manifest silver_ordinal processing_version "
    "input_fingerprint raw_fingerprint filter_version extraction_version duplicate_algorithm "
    "duplicate_of_article_key late_arrival revision"
)
IDENTIFIER = re.compile(r"[A-Za-z0-9_-]{1,128}")
DEFAULT_LIMIT = 25
MAX_LIMIT = 100


class RequestError(Exception):
    def __init__(self, status, message, revision=None):
        super().__init__(message)
        self.status = status
        self.body = {"error": message}
        if revision is not None:
            self.body["revision"] = revision


def _projection(fields):
    return {field: 1 for field in fields.split()}


def _public(doc, fields, identity):
    if doc is None:
        return None
    data = {field: doc[field] for field in fields.split() if field in doc}
    data[identity] = doc["_id"]
    for name in ("vehicles", "vehicles_involved", "review_reasons", "reasons"):
        if isinstance(data.get(name), str):
            try:
                data[name] = json.loads(data[name])
            except json.JSONDecodeError:
                pass
    for name in ("url", "normalized_url"):
        if name in data:
            try:
                url = urlsplit(data[name] or "")
                if url.scheme not in ("http", "https") or not url.hostname or "\\" in url.netloc:
                    raise ValueError("Invalid article URL")
                data[name] = url._replace(
                    netloc=url.netloc.rsplit("@", 1)[-1], query="", fragment=""
                ).geturl()
            except (TypeError, ValueError):
                data[name] = None
    for name in ("bronze_reference", "silver_manifest", "feature_manifest"):
        if name in data and data[name] is not None:
            ref = data[name]
            if (
                not isinstance(ref, str)
                or ".." in ref
                or not re.fullmatch(
                    r"(bronze|silver/(stream|batch))/[0-9A-Za-z_./-]+\.manifest\.json(#[0-9]+)?",
                    ref,
                )
            ):
                data[name] = None
    return data


def _cursor(scope, revision, last):
    payload = json.dumps([scope, revision, last], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(payload).decode().rstrip("=")


def _position(token, scope, revision):
    if not re.fullmatch("[A-Za-z0-9_-]{1,1024}", token):
        raise RequestError(400, "Invalid cursor")
    try:
        payload = json.loads(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
        if not isinstance(payload, list):
            raise ValueError
        route, version, last = payload
        if route != scope or type(version) is not int or not IDENTIFIER.fullmatch(last):
            raise ValueError
    except (TypeError, ValueError):
        raise RequestError(400, "Invalid cursor") from None
    if version != revision:
        raise RequestError(409, "Revision changed. Restart pagination.", revision)
    return last


def _page(collection, fields, predicate, scope, params, revision, session):
    value = params.get("limit", str(DEFAULT_LIMIT))
    if not re.fullmatch("[1-9][0-9]{0,2}", value) or int(value) > MAX_LIMIT:
        raise RequestError(400, "Expected limit between 1 and 100")
    size = int(value)
    if "cursor" in params:
        predicate["_id"] = {"$gt": _position(params["cursor"], scope, revision)}
    docs = list(
        collection.find(predicate, _projection(fields), session=session)
        .sort("_id", 1)
        .limit(size + 1)
    )
    return {
        "items": [_public(doc, fields, "article_key") for doc in docs[:size]],
        "next_cursor": _cursor(scope, revision, docs[size - 1]["_id"])
        if len(docs) > size
        else None,
    }


def lookup(db, target):
    """One snapshot spans the revision fence and all selected detail documents."""
    try:
        parsed = urlsplit(target)
        if parsed.scheme or parsed.netloc or parsed.fragment or len(target) > 2048:
            raise ValueError
        path = unquote(parsed.path, errors="strict")
        pairs = (
            parse_qsl(parsed.query, strict_parsing=True, keep_blank_values=True, max_num_fields=4)
            if parsed.query
            else []
        )
        params = dict(pairs)
        if len(params) != len(pairs):
            raise ValueError
    except ValueError:
        raise RequestError(400, "Invalid request") from None
    event = re.fullmatch(r"/events/([a-zA-Z0-9_-]{1,128})(/members)?", path)
    article = re.fullmatch(r"/articles/([a-zA-Z0-9_-]{1,128})(/provenance)?", path)
    if not (event or article or path in ("/health", "/revision", "/reviews")):
        raise RequestError(404, "Unknown route")
    allowed = {"revision"}
    if path == "/reviews" or (event and event[2]):
        allowed.update(("limit", "cursor"))
    if path == "/reviews":
        allowed.add("status")
        if params.get("status", "pending") not in ("pending", "resolved"):
            raise RequestError(400, "Unknown review status")
    if set(params) - allowed or not re.fullmatch(r"[0-9]{1,19}", params.get("revision", "0")):
        raise RequestError(400, "Invalid query parameters")

    with stage("serving_snapshot"), db.client.start_session(snapshot=True) as session:
        head = db.head.find_one({"_id": "gold"}, {"revision": 1}, session=session)
        if not head or type(head.get("revision")) is not int:
            raise RequestError(503, "Gold has not been initialized")
        revision = head["revision"]
        if "revision" in params and int(params["revision"]) != revision:
            raise RequestError(409, "Revision changed. Refresh the detail view.", revision)
        response = {"revision": revision}

        def read(collection, key, fields, identity="article_key"):
            item = collection.find_one({"_id": key}, _projection(fields), session=session)
            return _public(item, fields, identity)

        if path == "/health":
            response["status"] = "ready"
        elif path == "/reviews":
            status = params.get("status", "pending")
            response.update(
                _page(
                    db.reviews,
                    REVIEW,
                    {"status": status},
                    path + "/" + status,
                    params,
                    revision,
                    session,
                )
            )
        elif event:
            info = read(db.events, event[1], EVENT, "event_id")
            if info is None:
                raise RequestError(404, "Event not found", revision)
            if event[2]:
                response.update(
                    _page(db.links, LINK, {"event_id": event[1]}, path, params, revision, session)
                )
            else:
                response["event"] = info
        elif article:
            key = article[1]
            if article[2]:
                provenance = read(db.catalog, key, PROVENANCE)
                if provenance is None:
                    raise RequestError(404, "Catalog provenance not found", revision)
                response["provenance"] = provenance
            else:
                canonical = read(db.articles, key, ARTICLE)
                catalog = read(db.catalog, key, CATALOG)
                if not canonical and not catalog:
                    raise RequestError(404, "Article not found", revision)
                response.update(
                    article=canonical,
                    catalog=catalog,
                    membership=read(db.links, key, LINK),
                    review=read(db.reviews, key, REVIEW),
                )
        return response


def _time(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    raise TypeError("Unsupported field type")


def response(db, target):
    try:
        return 200, json.dumps(
            lookup(db, target), default=_time, ensure_ascii=False, allow_nan=False
        ).encode("utf8")
    except RequestError as error:
        return error.status, json.dumps(error.body).encode()
    except Exception:
        # Driver exceptions can contain connection details. Do not echo them.
        return 503, b'{"error":"MongoDB Gold unavailable"}'


def serve(db, address):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass  # avoid logging article IDs and query strings

        def do_GET(self):
            status, payload = response(db, self.path)
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    with ThreadingHTTPServer(address, Handler) as server:
        server.serve_forever()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8092)
    args = parser.parse_args()
    with MongoClient(
        os.environ["PHASE7_MONGO_URI"],
        tz_aware=True,
        serverSelectionTimeoutMS=5000,
        timeoutMS=10000,
    ) as client:
        serve(client[os.environ.get("PHASE7_MONGO_DB", "phase7_gold")], (args.host, args.port))


if __name__ == "__main__":
    main()
