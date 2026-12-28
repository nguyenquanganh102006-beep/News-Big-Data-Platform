"""Phase 6 immutable reference v2. Heavy modules load only after host checks."""
from hashlib import sha256
import json
from pathlib import Path

VERSION = "2.0"
ROOT = Path(__file__).resolve().parent
LEGACY = ROOT.parent/"results/expected_queries"
OVERRIDES = {"AQ2.A5","AQ8"}


def _read(path):
    return json.loads(path.read_bytes())


def catalog():
    return _read(ROOT/"queries.json")


def expected(qid):
    checks = _read(ROOT/"expected_queries/checksums.json")
    if qid not in checks:
        raise KeyError(qid)
    folder = ROOT/"expected_queries" if qid in OVERRIDES else LEGACY
    rows = _read(folder/f"{qid}.json")
    body = json.dumps(rows,sort_keys=True,ensure_ascii=False,separators=(",",":"),allow_nan=False)
    if checks[qid] != dict(rows=len(rows),sha256=sha256(body.encode()).hexdigest()):
        raise ValueError("Changed locked reference "+qid)
    return rows


def transitions(frames):
    from .updates import transitions as generate
    yield from generate(frames)


def summarize(frames):
    from .updates import summarize as summary
    return summary(frames)
