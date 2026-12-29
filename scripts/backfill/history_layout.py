"""Select separate destinations when the prior checkpoint belongs to a different build."""

import os
from pathlib import Path


PROFILE = os.environ.get("PHASE7_HISTORY_PROFILE", "live")
if PROFILE not in {"live", "mongo"}:
    raise ValueError("Unknown PHASE7_HISTORY_PROFILE")
REBUILD = PROFILE == "mongo"
ROOT = Path("data_artifacts/phase7") / (
    "historical_backfill_mongo" if REBUILD else "historical_backfill"
)
WORKER = "a2-history-mongo-v4" if REBUILD else "a2-history-v4"
SUPPLEMENT = "a2-supplement-mongo" if REBUILD else "a2-supplement"
DB = "phase7_live_mongo" if REBUILD else "phase7_live"
PREFIX = "/a2_live_mongo" if REBUILD else "/a2_live"
