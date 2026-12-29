"""Run a Gold transaction smoke test in a disposable database."""

import argparse
from uuid import uuid4

from pymongo import MongoClient

from news_platform.database.gold import GoldStore, RevisionConflict, read_outbox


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
            assert (
                store.commit("batch-a", current, {}, {"events": ["event-a"]}, source="batch") == 2
            )
            final, snapshot = store.snapshot()
            assert final == 2 and not snapshot["events"]
            assert store.db.revisions.count_documents({}) == 2
            links = [
                {"_id": key, "event_id": event}
                for key, event in (("a", "one"), ("b", "one"), ("c", "two"))
            ]
            assert (
                store.commit(
                    "seed",
                    2,
                    {"links": links, "catalog": [{"_id": key} for key in "abc"]},
                    {},
                    source="stream",
                )
                == 3
            )
            revision, subset = store.snapshot(article_key="a")
            assert revision == 3 and [r["_id"] for r in subset["catalog"]] == ["a"]
            assert len(subset["links"]) == 3
            for expected, label, key, before, after in [
                (3, "merge", "c", "two", "one"),
                (4, "split", "b", "one", "three"),
                (5, "unlink", "a", "one", None),
                (6, "promote", "a", None, "three"),
            ]:
                patch = {"links": [{"_id": key, "event_id": after}]} if after else {}
                deletes = {} if after else {"links": [key]}
                for _ in range(2):
                    assert (
                        store.commit(label, expected, patch, deletes, source="batch")
                        == expected + 1
                    )
                assert store.db.revisions.find_one({"_id": expected + 1})["membership_changes"] == [
                    {"article_key": key, "before": before, "after": after}
                ]
            assert store.db.revisions.count_documents({}) == 7
            large = [{"_id": str(i), "body": "x" * 1_000_000} for i in range(17)]
            assert store.commit("large", 7, {"catalog": large}, {}, source="batch") == 8
            header = store.db.revisions.find_one({"_id": 8})
            assert header["chunks"] == 3
            assert read_outbox(store.db, header)["upserts"]["catalog"] == [
                dict(row, revision=8) for row in large
            ]
            store.db.revision_chunks.delete_one({"_id": "8:1"})
            try:
                read_outbox(store.db, header)
            except ValueError as error:
                assert "Missing chunk" in str(error)
            else:
                raise AssertionError("Accepted incomplete batch")
        finally:
            client.drop_database(name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uri", required=True)
    verify(parser.parse_args().uri)
    print("Gold transaction, replay, revision fence and outbox passed.")
