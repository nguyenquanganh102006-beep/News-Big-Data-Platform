"""Private DynamoDB Local typed KV snapshot and equivalent DuckDB KV control."""
import json
import re
import time
from uuid import uuid4

from serving_couchdb import fixture, manifest_hash
from serving_snapshot import canonical


def key(pk, sk):
    return {"pk": {"S": pk}, "sk": {"S": sk}}


def item(pk, sk, payload):
    return dict(key(pk, sk), payload={"S": payload})


def create(client):
    table = "role_p3_" + uuid4().hex
    client.create_table(TableName=table, BillingMode="PAY_PER_REQUEST",
                        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"},
                                   {"AttributeName": "sk", "KeyType": "RANGE"}],
                        AttributeDefinitions=[{"AttributeName": k, "AttributeType": "S"} for k in ("pk", "sk")])
    client.get_waiter("table_exists").wait(TableName=table, WaiterConfig={"Delay": 1, "MaxAttempts": 60})
    return table


class Dynamo:
    def __init__(self, client, table):
        if not re.fullmatch("role_p3_[a-f0-9]{32}", table):
            raise ValueError("Expected a private table")
        self.client, self.table = client, table
        self.retries = 0

    def put(self, pk, sk, payload, previous=None):
        params = {"ConditionExpression": "attribute_not_exists(pk)"}
        if previous is not None:
            params = {"ConditionExpression": "#p = :old", "ExpressionAttributeNames": {"#p": "payload"},
                      "ExpressionAttributeValues": {":old": {"S": previous}}}
        try:
            self.client.put_item(TableName=self.table, Item=item(pk, sk, payload), **params)
        except self.client.exceptions.ConditionalCheckFailedException as exc:
            raise ValueError("Publication or generation conflict") from exc

    def get(self, pk, sk):
        row = self.client.get_item(TableName=self.table, Key=key(pk, sk), ConsistentRead=True).get("Item")
        return None if row is None else row["payload"]["S"]

    def write(self, pk, rows):
        for start in range(0, len(rows), 25):
            batch = [{"PutRequest": {"Item": item(pk, k, v)}} for k, v in rows[start:start+25]]
            for attempt in range(9):
                reply = self.client.batch_write_item(RequestItems={self.table: batch})
                batch = reply.get("UnprocessedItems", {}).get(self.table, [])
                if not batch:
                    break
                self.retries += 1
                time.sleep(min(1, .02 * 2**attempt))
            if batch:
                raise RuntimeError("Unprocessed DynamoDB facts remain")

    def read(self, pk):
        params = dict(TableName=self.table, ConsistentRead=True, KeyConditionExpression="pk = :pk",
                      ExpressionAttributeValues={":pk": {"S": pk}})
        while True:
            response = self.client.query(**params)
            for row in response["Items"]:
                if row["pk"]["S"] != pk:
                    raise ValueError("Unexpected generation")
                yield row["sk"]["S"], row["payload"]["S"]
            cursor = response.get("LastEvaluatedKey")
            if not cursor:
                return
            if cursor == params.get("ExclusiveStartKey"):
                raise ValueError("Stalled DynamoDB cursor")
            params["ExclusiveStartKey"] = cursor


class DuckKV:
    def __init__(self, db):
        self.db = db
        db.execute("CREATE TABLE kv(pk VARCHAR, sk VARCHAR, payload VARCHAR NOT NULL, PRIMARY KEY(pk,sk))")

    def put(self, pk, sk, payload, previous=None):
        if previous is None:
            row = self.db.execute("INSERT INTO kv VALUES(?,?,?) ON CONFLICT DO NOTHING RETURNING pk",
                                  [pk, sk, payload]).fetchone()
        else:
            row = self.db.execute("UPDATE kv SET payload=? WHERE pk=? AND sk=? AND payload=? RETURNING pk",
                                  [payload, pk, sk, previous]).fetchone()
        if not row:
            raise ValueError("Publication or generation conflict")

    def get(self, pk, sk):
        row = self.db.execute("SELECT payload FROM kv WHERE pk=? AND sk=?", [pk, sk]).fetchone()
        return None if not row else row[0]

    def write(self, pk, rows):
        if rows:
            self.db.execute("INSERT INTO kv SELECT ?, unnest(?), unnest(?)",
                            [pk, [k for k, _ in rows], [v for _, v in rows]])

    def read(self, pk):
        return iter(self.db.execute("SELECT sk,payload FROM kv WHERE pk=? ORDER BY sk", [pk]).fetchall())


def facts(directory):
    manifest, payloads = fixture(directory)
    rows = sorted((f'{spec["name"]}:{i:012d}', canonical(row))
                  for spec, data in zip(manifest["objects"], payloads) for i, row in enumerate(data))
    return manifest, rows


def stage(store, directory, generation, interrupt=False):
    if not re.fullmatch("[a-f0-9]{32}", generation):
        raise ValueError("Expected an isolated generation")
    manifest, rows = facts(directory)
    checksum = manifest_hash(manifest)
    store.put("claim", generation, checksum)
    if interrupt:
        store.write(generation, rows[:1])
        return
    store.write(generation, rows)
    store.put("manifest", generation, canonical(manifest))


def validate(store, directory, generation):
    manifest, rows = facts(directory)
    if store.get("manifest", generation) != canonical(manifest):
        raise ValueError("Incomplete or incorrect manifest")
    checksum = manifest_hash(manifest)
    if store.get("claim", generation) != checksum or list(store.read(generation)) != rows:
        raise ValueError("Incorrect KV snapshot")
    if rows:
        for i in sorted({0, len(rows)//2, len(rows)-1}):
            if store.get(generation, rows[i][0]) != rows[i][1]:
                raise ValueError("Point read differs")
    return dict(generation=generation, manifest_sha256=checksum, rows=len(rows),
                objects={spec["name"]: spec["rows"] for spec in manifest["objects"]})


def publish(store, directory, namespace, generation, previous=None):
    verified = validate(store, directory, generation)
    revision = 1 if previous is None else json.loads(previous)["revision"] + 1
    pointer = canonical(dict(verified, revision=revision))
    store.put("current", namespace, pointer, previous)
    if store.get("current", namespace) != pointer:
        raise ValueError("Publication was superseded")
    return pointer
