"""Prove out-of-order ingestion and unsupported envelope quarantine on the isolated stack."""
import argparse
from datetime import timedelta
import json
from pathlib import Path
import time
from uuid import uuid4

from pymongo import MongoClient

from phase7.fault_probe import MONGO, STACK, fixture, preflight, verify_shards
from phase7.storage import digest, json_bytes
from phase7.system_benchmark import command, now, publish_fixture, ready_messages


def verify(db):
    _, before = preflight(db)
    run = uuid4().hex
    rows = fixture(run, 2)
    rows[1]["pub_date"] = (now() - timedelta(hours=2)).isoformat()
    evidence = []
    for index, row in enumerate(rows):
        submission = publish_fixture(STACK, [row], uuid4().hex, 60)
        key, = submission["messages"].values()
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            article = db.catalog.find_one({"_id": key})
            if article:
                break
            time.sleep(.5)
        else:
            raise TimeoutError("Missing streaming receipt")
        evidence.append({"late": article["late_arrival"], "revision": article["revision"],
                         "lineages": verify_shards(db, submission)})
        if not index:
            time.sleep(2)
    if not evidence[1]["late"]:
        raise RuntimeError("Late input was not flagged")
    # Keep the Bronze reference, checksum, payload and message ID valid so
    # the schema version is the only reason for quarantine.
    original = db.catalog.find_one({"_id": key})
    manifest, ordinal = original["bronze_reference"].rsplit("#", 1)
    read_manifest = ("from phase7.storage import WebHDFS; import sys; "
                     "print(WebHDFS().read(sys.argv[1]).decode())")
    meta = json.loads(command([*STACK, "exec", "-T", "stream", "python", "-c", read_manifest, manifest]))
    from phase7.relay import envelope
    message = envelope(row, manifest, meta, int(ordinal))
    assert message["message_id"] in submission["messages"]
    invalid = json_bytes(dict(message, schema_version=999))
    identity = digest(invalid)
    send = """
from phase7.relay import connect_broker, QUEUE
import sys
conn,ch = connect_broker()
ch.basic_publish(exchange='', routing_key=QUEUE, body=sys.stdin.buffer.read(), mandatory=True)
conn.close()
"""
    command([*STACK, "exec", "-T", "relay", "python", "-c", send], stdin=invalid.decode())
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        if db.quarantine_receipts.find_one({"_id": identity}) and not any(ready_messages(STACK).values()):
            break
        time.sleep(1)
    else:
        raise TimeoutError("Quarantine or ACK did not complete")
    read = "from phase7.storage import WebHDFS; print(WebHDFS().read('quarantine/" + identity + ".json').decode())"
    archived = command([*STACK, "exec", "-T", "stream", "python", "-c", read]).strip()
    if archived != invalid.decode() or db.head.find_one({"_id": "gold"})["revision"] != before["revision"] + 2:
        raise RuntimeError("Unexpected archive or extra commit")
    return {"articles": evidence, "unsupported_schema": 999, "archive_sha256": identity,
            "quarantine_verified": True, "initial_revision": before["revision"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated", required=True, action="store_true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with MongoClient(MONGO, serverSelectionTimeoutMS=5000) as client:
        result = verify(client.phase7_gold)
    with args.output.open("x", encoding="utf8") as out:
        json.dump(result, out, indent=2)
        out.write("\n")
    print(result)
