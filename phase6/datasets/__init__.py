"""Immutable analytics inputs. Public manifests are checked independently of local copies."""
import json
from pathlib import Path

ROOT = Path("data_artifacts/phase6/datasets")
LOCKS = Path(__file__).resolve().parent / "manifests"
NAMES = ("events", "articles", "links", "reviews", "extracted", "catalog")
SIZES = {"S": 1496, "M": 5000, "L": 15000, "XL": 100000}
VERSION = "2.0"


def locations(size, axis="e2e"):
    if size not in SIZES or axis not in ("gold", "e2e"):
        raise ValueError("Invalid dataset")
    sub = Path() if size == "S" else Path("v3")/axis
    return ROOT/sub/size, LOCKS/sub/f"{size}.json"


def manifest(size, axis="e2e"):
    return json.loads(locations(size, axis)[1].read_bytes())


def load(size, axis="e2e"):
    """Verify bytes before loading any tables. Never include these reads in warm latency."""
    from .validator import read_verified
    return read_verified(locations(size, axis)[0], manifest(size, axis))
