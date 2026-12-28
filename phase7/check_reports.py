"""Read every analytical capability on a stable integration stack with at least one event."""
import argparse
import os
import json
from pathlib import Path
from urllib.parse import urlencode

from pymongo import MongoClient
from phase7.analytics import CAPABILITIES, CAPABILITY_PATH
from phase7.fault_probe import API, MONGO
from phase7.system_benchmark import http, mongo_head


def verify():
    with MongoClient(MONGO, serverSelectionTimeoutMS=5000) as client:
        db = client[os.environ.get("PHASE7_MONGO_DB", "phase7_gold")]
        before = mongo_head(db)
        event = db.events.find_one({}, {"_id": 1})
        if not event:
            raise RuntimeError("An event is required for H3")
        params = {"H1": {"term": "tai nan", "fold": "true"}, "H2": {"language": "vi"},
                  "H3": {"event_id": event["_id"]}}
        results = {}
        for code in CAPABILITIES:
            suffix = "?" + urlencode(params[code]) if code in params else ""
            payload, ms = http(API + CAPABILITY_PATH + code + suffix)
            if payload.get("revision") != (None if code == "I2" else before):
                raise RuntimeError(f"Unexpected Gold revision for {code}")
            if payload.get("capability") != code or "result" not in payload:
                raise RuntimeError(f"Unexpected payload for {code}")
            results[code] = {"ms": round(ms, 3), "status": payload["reference_status"]}
        if mongo_head(db) != before or len(results) != 28:
            raise RuntimeError("Unstable revision or incomplete coverage")
        return {"revision": before, "checks": results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = verify()
    with args.output.open("x", encoding="utf-8") as destination:
        json.dump(result, destination, indent=2)
        destination.write("\n")
    print(f"Verified {len(result['checks'])} capabilities at revision {result['revision']}")
