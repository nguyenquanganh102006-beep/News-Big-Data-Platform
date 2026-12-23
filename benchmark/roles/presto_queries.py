"""Bounded PrestoDB statement client, isolated memory catalog and W6 SQL parity."""
from datetime import date, datetime, timezone
from hashlib import sha256
import re
import time
from urllib.parse import urlsplit

import requests
from serving_snapshot import canonical


TABLES = ("events", "articles", "event_articles", "match_reviews")


class Presto:
    def __init__(self, schema):
        if not re.fullmatch("p5_[0-9a-f]{32}", schema):
            raise ValueError("Unexpected trial schema")
        self.schema = schema
        self.client = requests.Session()
        self.client.trust_env = False
        self.client.headers.update({"X-Presto-User": "benchmark", "X-Presto-Time-Zone": "UTC",
                                    "X-Presto-Catalog": "memory", "X-Presto-Schema": "default"})

    def close(self):
        self.client.close()

    def query(self, sql, timeout=180):
        endpoint = "http://serving-presto:8080"
        deadline = time.monotonic() + timeout
        response = self.client.post(endpoint+"/v1/statement", data=sql.encode("utf8"),
                                    timeout=(5, 30), allow_redirects=False)
        rows = []
        while True:
            response.raise_for_status()
            value = response.json()
            if "error" in value:
                error = value["error"]
                raise ValueError(f"{error.get('errorName')}: {error.get('message')}"[:400])
            rows.extend(value.get("data") or [])
            if not value.get("nextUri"):
                if value.get("stats", {}).get("state") != "FINISHED":
                    raise RuntimeError("Unfinished Presto statement")
                return rows
            if time.monotonic() >= deadline:
                raise TimeoutError("Presto query deadline exceeded")
            cursor = urlsplit(value["nextUri"])
            if not cursor.path.startswith("/v1/statement/"):
                raise ValueError("Unexpected result cursor")
            path = cursor.path + ("?" + cursor.query if cursor.query else "")
            response = self.client.get(endpoint+path, timeout=(5, 30), allow_redirects=False)


def literal(value):
    if value is None:
        return "NULL"
    if type(value) is int:
        return str(value)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("Naive dashboard timestamp")
        value = str(value.astimezone(timezone.utc))
    if isinstance(value, date):
        value = value.isoformat()
    if type(value) is not str or "\x00" in value:
        raise ValueError("Unsupported normalized SQL value")
    return "'" + value.replace("'", "''") + "'"


def render(sql, params):
    pieces = sql.replace("position(lower(?) IN lower(title))", "strpos(lower(title), lower(?))").split("?")
    if len(pieces) != len(params)+1:
        raise ValueError("Incorrect SQL parameter count")
    return pieces[0] + "".join(literal(value)+suffix for value, suffix in zip(params, pieces[1:]))


def fingerprint(rows):
    return sha256(canonical(rows).encode("utf8")).hexdigest()


def stage(db, presto):
    from query_pack import logical_result
    presto.query("CREATE SCHEMA memory." + presto.schema)
    presto.client.headers["X-Presto-Schema"] = presto.schema
    report = {}
    for table in TABLES:
        cursor = db.execute("SELECT * FROM " + table)
        fields = []
        for name, dtype, *_ in cursor.description:
            if not re.fullmatch("[a-z_]+", name):
                raise ValueError("Unexpected column")
            kind = {"BIGINT": "bigint", "VARCHAR": "varchar", "DATE": "varchar",
                    "TIMESTAMP WITH TIME ZONE": "varchar"}[str(dtype)]
            fields.append(f'"{name}" {kind}')
        rows = cursor.fetchall()
        begin = time.perf_counter()
        presto.query(f"CREATE TABLE {table} (" + ",".join(fields) + ")")
        sent = 0
        for i in range(0, len(rows), 100):
            records = ["(" + ",".join(map(literal, row)) + ")" for row in rows[i:i+100]]
            query = f"INSERT INTO {table} VALUES " + ",".join(records)
            sent += len(query.encode("utf8"))
            presto.query(query)
        duration = time.perf_counter()-begin
        actual = sorted(map(canonical, presto.query("SELECT * FROM " + table)))
        expected = sorted(map(canonical, logical_result(rows)))
        if actual != expected:
            raise ValueError("Presto table differs: " + table)
        report[table] = dict(rows=len(rows), sha256=fingerprint(actual), create_insert_s=duration,
                             insert_sql_bytes=sent)
    return report
