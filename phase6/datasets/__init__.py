"""Immutable analytics inputs. Public manifests are checked independently of local copies."""
import json
from pathlib import Path

ROOT = Path("data_artifacts/phase6/datasets")
LOCKS = Path(__file__).resolve().parent / "manifests"
NAMES = ("events", "articles", "links", "reviews", "extracted", "catalog")
SIZES = {"S": 1496, "M": 5000, "L": 15000}
VERSION = "2.0"


def manifest(size):
    if size not in SIZES:
        raise ValueError("Expected S, M or L")
    return json.loads((LOCKS/f"{size}.json").read_bytes())


def load(size):
    """Verify bytes before loading any tables. Never include these reads in warm latency."""
    from .validator import read_verified
    return read_verified(ROOT/size, manifest(size))
