"""Run a Gold transaction smoke test in a disposable database."""
import argparse
from uuid import uuid4

from pymongo import MongoClient

from .gold import GoldStore, RevisionConflict


def verify(uri):
    with MongoClient(uri, serverSelectionTimeoutMS=5000) as client:
        name = f"phase7_verify_{uuid4().hex}"
        store = GoldStore(client[name])
        try:
            store.initialize()
            initial, _ = store.snapshot()
            event = {"events": [{"_id": "event-a"}]}
            assert initial == 0
            assert store.commit("stream-a", initial, event, {}, source="stream") == 1
            assert store.commit("stream-a", initial, event, {}, source="stream") == 1
            try:
                store.commit("batch-a", initial, {}, {"events": ["event-a"]}, source="batch")
            except RevisionConflict:
                pass
            else:
                raise AssertionError("Stale batch committed")
            current, snapshot = store.snapshot()
            assert current == 1 and snapshot["events"][0]["_id"] == "event-a"
            assert store.commit("batch-a", current, {}, {"events": ["event-a"]}, source="batch") == 2
            final, snapshot = store.snapshot()
            assert final == 2 and not snapshot["events"]
            assert store.db.revisions.count_documents({}) == 2
        finally:
            client.drop_database(name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True)
    verify(parser.parse_args().uri)
    print("Gold transaction, replay, revision fence and outbox passed.")
