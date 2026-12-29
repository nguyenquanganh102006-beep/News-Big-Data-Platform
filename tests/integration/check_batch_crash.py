"""Crash a disposable worker immediately before/after the real MongoDB commit."""

from datetime import date, timedelta
import argparse
import json
import os
import subprocess
import sys
import time
from uuid import uuid4

from news_platform.database.gold import GoldStore
from news_platform.streaming.relay import mongo
from news_platform.batch.schedule import backfill
from news_platform.storage.medallion import Medallion, WebHDFS


DAY = date(2026, 6, 14)


def worker(name, stage):
    client, _ = mongo()
    try:
        store = GoldStore(client[name])
        storage = Medallion(WebHDFS(root="/" + name))
        commit = store.commit

        def fault(*args, **kwargs):
            if stage == "after":
                commit(*args, **kwargs)
            os._exit(79)

        store.commit = fault
        list(backfill(store, storage, DAY, DAY + timedelta(days=1), enrich=False))
    finally:
        client.close()


def verify():
    from tests.integration.test_stream import article

    client, origin = mongo()
    name = "phase7_crash_" + uuid4().hex
    try:
        if origin.name != "phase7_gold" or WebHDFS().root != "/a2":
            raise RuntimeError("Use only the Phase 7 integration stack")
        store = GoldStore(client[name])
        store.initialize()
        storage = Medallion(WebHDFS(root="/" + name))
        storage.publish("bronze", DAY.isoformat(), "one", [article()])
        results = []
        for stage in ("before", "after"):
            proc = subprocess.run(
                [
                    sys.executable,
                    "-c",
                    "from tests.integration.check_batch_crash import worker; import sys; worker(*sys.argv[1:])",
                    name,
                    stage,
                ],
                timeout=120,
            )
            if proc.returncode != 79:
                raise RuntimeError(f"Did not reach {stage} injection point")
            expected = int(stage == "after")
            if store.snapshot()[0] != expected or store.db.catalog.count_documents({}) != expected:
                raise RuntimeError("Partial commit")
            ((_, manifest),) = storage.manifests("silver/batch")
            assert len(storage.rows(manifest)) == 1
            results.append({"exit": proc.returncode, "stage": stage, "revision": expected})
        start = time.monotonic()
        (receipt,) = backfill(store, storage, DAY, DAY + timedelta(days=1), enrich=False)
        assert (
            receipt["revision"]
            == store.snapshot()[0]
            == store.db.revisions.count_documents({})
            == 1
        )
        return {"crashes": results, "replay": receipt, "replay_seconds": time.monotonic() - start}
    finally:
        client.drop_database(name)
        client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated", action="store_true", required=True)
    parser.parse_args()
    print(json.dumps(verify()))
