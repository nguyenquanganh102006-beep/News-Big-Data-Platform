"""Local-only P3 DynamoDB SDK control. Crash during staging, then reopen and compare."""
from pathlib import Path
from contextlib import closing
import json
import os
import shutil
import sys
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
import duckdb
from a2.config import atomic_json
from experiment import digest, core_fingerprint, current
from serving_dynamo import create, Dynamo, DuckKV, stage, validate, publish, item, key
from serving_fixture_cases import synthetic_fixture
from serving_snapshot import export_duckdb


def connect():
    import boto3
    from botocore.config import Config
    client = boto3.client("dynamodb", region_name="us-east-1", endpoint_url="http://serving-dynamo:8000",
                          aws_access_key_id="localbenchmark", aws_secret_access_key="localbenchmark",
                          config=Config(proxies={}, connect_timeout=3, read_timeout=45, retries={"max_attempts": 1}))
    for attempt in range(30):
        try:
            client.list_tables(Limit=1)
            return client
        except Exception:
            if attempt == 29:
                raise
            time.sleep(1)


def reject(call, reason):
    try:
        call()
    except ValueError as exc:
        if reason not in str(exc):
            raise
    else:
        raise AssertionError("Invalid publication accepted")


def native_transaction(client, table):
    names = ("event", "link", "summary", "review")
    def writes(value):
        return [{"Put": {"TableName": table, "Item": item("native", name, value)}} for name in names]
    client.transact_write_items(TransactItems=writes("v1"))
    changes = writes("v2")
    changes[2]["Put"]["ConditionExpression"] = "attribute_not_exists(pk)"
    try:
        client.transact_write_items(TransactItems=changes)
    except client.exceptions.TransactionCanceledException as exc:
        assert "ConditionalCheckFailed" in str(exc)
    else:
        raise AssertionError("Invalid write was accepted")
    store = Dynamo(client, table)
    assert [store.get("native", name) for name in names] == ["v1"] * 4
    client.transact_write_items(TransactItems=writes("v3"))
    assert [store.get("native", name) for name in names] == ["v3"] * 4


def crash(target, client):
    directory = synthetic_fixture(target)
    dbfile = target / "changed.duckdb"
    shutil.copyfile(target / "synthetic.duckdb", dbfile)
    with duckdb.connect(str(dbfile)) as db:
        db.execute("UPDATE canonical_probe SET deaths=7 WHERE id=1")
    updated = target / "changed"
    export_duckdb(dbfile, updated, "canonical_")
    table = create(client)
    store = Dynamo(client, table)
    first, partial = uuid4().hex, uuid4().hex
    stage(store, directory, first)
    previous = publish(store, directory, "synthetic", first)
    stage(store, updated, partial, interrupt=True)
    assert len(list(store.read(partial))) == 1 and store.get("manifest", partial) is None
    atomic_json(target / "interrupted.json", dict(table=table, previous=previous, first=first, partial=partial))
    os._exit(73)


def verify(target, client, fixtures):
    interrupted = json.loads((target / "interrupted.json").read_bytes())
    table = interrupted["table"]
    store = Dynamo(client, table)
    previous, first, partial = (interrupted[k] for k in ("previous", "first", "partial"))
    old, updated = target / "synthetic_fixture", target / "changed"
    assert store.get("current", "synthetic") == previous and len(list(store.read(partial))) == 1
    reject(lambda: publish(store, updated, "synthetic", partial, previous), "Incomplete")
    assert store.get("current", "synthetic") == previous
    fresh = uuid4().hex
    stage(store, updated, fresh)
    pointer = publish(store, updated, "synthetic", fresh, previous)
    reject(lambda: publish(store, old, "synthetic", first, previous), "conflict")
    assert store.get("current", "synthetic") == pointer
    validate(store, old, first)
    native_transaction(client, table)
    prepared = json.loads((fixtures / "fixture_validation.json").read_bytes())
    assert prepared["status"] == "passed" and prepared["core_sha256"] == core_fingerprint()
    checked = {}
    with tempfile.TemporaryDirectory(dir="/work", prefix="dynamo-") as scratch:
        with duckdb.connect(str(Path(scratch) / "kv.duckdb")) as db:
            control = DuckKV(db)
            for mode in ("canonical", "provisional"):
                directory = fixtures / mode
                assert digest(directory / "manifest.json") == prepared["modes"][mode]["manifest_sha256"]
                generation = uuid4().hex
                elapsed = {}
                for name, adapter in [("duckdb", control), ("dynamodb_local", store)]:
                    started = time.perf_counter()
                    stage(adapter, directory, generation)
                    middle = time.perf_counter()
                    publish(adapter, directory, mode, generation)
                    elapsed[name] = dict(stage_s=middle-started, verify_publish_s=time.perf_counter()-middle)
                assert control.get("current", mode) == store.get("current", mode)
                assert list(control.read(generation)) == list(store.read(generation))
                checked[mode] = dict(json.loads(store.get("current", mode)), diagnostic=elapsed)
    atomic_json(target / "verified.json", dict(status="passed", generations=checked, retries=store.retries,
                stale_rejected=True, partial_hidden=True, previous_readable=True, native_rollback=True))


def reopen(target, client, fixtures):
    state = json.loads((target / "interrupted.json").read_bytes())
    checked = json.loads((target / "verified.json").read_bytes())
    store = Dynamo(client, state["table"])
    for mode, expected in checked["generations"].items():
        actual = json.loads(store.get("current", mode))
        assert actual == {k: v for k, v in expected.items() if k != "diagnostic"}
        assert validate(store, fixtures / mode, actual["generation"]) == {k: v for k, v in actual.items() if k != "revision"}
    assert all(store.get("native", k) == "v3" for k in ("event", "link", "summary", "review"))
    atomic_json(target / "reopened.json", dict(status="passed", local_restart_readback=True))


if __name__ == "__main__":
    exp = current(sys.argv[1]).resolve()
    target = (exp / "dynamo_checks" / sys.argv[2]).resolve()
    fixtures = (exp / "serving_fixtures" / sys.argv[3]).resolve()
    assert target.parent == exp / "dynamo_checks" and fixtures.parent == exp / "serving_fixtures"
    with closing(connect()) as client:
        if sys.argv[4] == "crash":
            crash(target, client)
        else:
            {"verify": verify, "reopen": reopen}[sys.argv[4]](target, client, fixtures)
