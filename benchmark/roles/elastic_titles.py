"""Literal title search over an isolated ES projection. One PIT per search pack."""
from contextlib import contextmanager
from hashlib import sha256
import re
import time

import requests
from serving_snapshot import canonical

FIELDS = ("article_key", "title", "source", "published_at")
TERMS = ("tai nạn", "crash", "TAI NẠN", "CRASH", "*", "?", "\\")
SORT = [{"published_at": {"order": "desc", "missing": "_last"}}, {"article_key": "asc"}]
MAPPING = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"},
    "mappings": {"dynamic": "strict", "properties": {
        "title": {"type": "text", "index": False},
        "source": {"type": "keyword", "index": False, "doc_values": False},
        "article_key": {"type": "keyword"}, "published_at": {"type": "keyword"},
        "folded": {"type": "wildcard"}}}}


def literal(term):
    if not isinstance(term, str) or not term.strip():
        raise ValueError("Missing search term")
    return "*" + re.sub(r"([\\*?])", r"\\\1", term.lower()) + "*"


def encode(row):
    doc = dict(zip(FIELDS, row, strict=True))
    if not doc["article_key"]:
        raise ValueError("Missing article key")
    doc["folded"] = doc["title"].lower() if doc["title"] is not None else None
    return doc


def document_id(key):
    return sha256(key.encode("utf8")).hexdigest()


class Titles:
    endpoint = "http://serving-elastic:9200"

    def __init__(self, index):
        if not re.fullmatch("w6-[0-9a-f]{32}", index):
            raise ValueError("Not a private search index")
        self.index = "/" + index
        self.session = requests.Session()
        self.session.trust_env = False

    def close(self):
        self.session.close()

    def call(self, method, path, **kwargs):
        reply = self.session.request(method, self.endpoint + path, allow_redirects=False,
                                     timeout=(5, 90), **kwargs)
        if not 200 <= reply.status_code < 300:
            raise RuntimeError(f"Elasticsearch HTTP {reply.status_code}: {reply.text[:400]}")
        data = reply.json()
        if data.get("timed_out") or data.get("_shards", {}).get("failed") or data.get("errors"):
            raise ValueError("Partial Elasticsearch response")
        return data

    def ready(self):
        deadline = time.monotonic()+240
        while time.monotonic() < deadline:
            try:
                info = self.call("GET", "/")
                assert info["version"]["number"] == "8.17.3"
                if self.call("GET", "/_cluster/health")["status"] in ("green", "yellow"):
                    return info["version"]["number"]
            except (requests.ConnectionError, requests.Timeout, RuntimeError):
                pass
            time.sleep(2)
        raise TimeoutError("Elasticsearch not ready")

    def build(self, rows):
        start = time.perf_counter()
        response = self.call("PUT", self.index, json=MAPPING)
        assert response["acknowledged"] and response["shards_acknowledged"]
        created = time.perf_counter()
        total = 0
        for i in range(0, len(rows), 500):
            chunk = rows[i:i+500]
            lines = []
            for row in chunk:
                lines.extend([canonical({"create": {"_id": document_id(row[0])}}), canonical(encode(row))])
            body = ("\n".join(lines)+"\n").encode("utf8")
            total += len(body)
            items = self.call("POST", self.index+"/_bulk", data=body,
                              headers={"Content-Type": "application/x-ndjson"})["items"]
            if len(items) != len(chunk) or any(x["create"]["status"] != 201 for x in items):
                raise ValueError("Missing indexed documents")
        sent = time.perf_counter()
        self.call("POST", self.index+"/_refresh")
        count = self.call("GET", self.index+"/_count")["count"]
        visible = time.perf_counter()
        assert count == len(rows)
        size = self.call("GET", self.index+"/_stats/store")["_all"]["primaries"]["store"]["size_in_bytes"]
        return dict(rows=count, create_s=created-start, encode_bulk_s=sent-created,
                    refresh_count_s=visible-sent, total_s=visible-start, bulk_bytes=total, store_bytes=size)

    @contextmanager
    def snapshot(self):
        pit = [self.call("POST", self.index+"/_pit?keep_alive=2m")["id"]]
        try:
            yield pit
        finally:
            result = self.call("DELETE", "/_pit", json={"id": pit[0]})
            if not result["succeeded"]:
                raise RuntimeError("Search context not released")

    def search(self, pit, term=None, size=500):
        query = {"match_all": {}} if term is None else {"wildcard": {"folded": {"value": literal(term)}}}
        body = {"query": query, "_source": list(FIELDS), "size": size, "sort": SORT,
                "track_total_hits": True}
        rows = []
        keys = set()
        expected = None
        while True:
            body["pit"] = {"id": pit[0], "keep_alive": "2m"}
            page = self.call("POST", "/_search?allow_partial_search_results=false", json=body)
            pit[0] = page["pit_id"]
            hits = page["hits"]
            if expected is None:
                expected = hits["total"]["value"]
            if hits["total"] != {"relation": "eq", "value": expected}:
                raise ValueError("Inexact search result count")
            for hit in hits["hits"]:
                key = hit["_source"]["article_key"]
                if key in keys:
                    raise ValueError("Duplicate hit in point-in-time search")
                keys.add(key)
                rows.append([hit["_source"][column] for column in FIELDS])
            if len(rows) == expected:
                return rows
            if len(rows) > expected or not hits["hits"] or body.get("search_after") == hits["hits"][-1]["sort"]:
                raise ValueError("Unexpected cursor or missing search results")
            body["search_after"] = hits["hits"][-1]["sort"]

    def update(self, row, delete=False):
        url = self.index+"/_doc/"+document_id(row[0])+"?refresh=wait_for"
        start = time.perf_counter()
        reply = self.call("DELETE", url) if delete else self.call("PUT", url, json=encode(row))
        elapsed = time.perf_counter()-start
        if reply["result"] not in (("deleted",) if delete else ("created", "updated")):
            raise ValueError("Unexpected document mutation")
        return dict(action=reply["result"], refresh_wait_inclusive_s=elapsed,
                    forced_refresh=reply.get("forced_refresh", False))
