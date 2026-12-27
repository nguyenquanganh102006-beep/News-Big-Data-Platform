"""Replay the frozen Kafka envelopes at the journal boundary, isolated from live A2."""
import hashlib
import json
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

from a2 import runtime, windows, processing
from a2.bulk_state import BulkState
from a2.state import State
from a2.config import BATCH_SECONDS, atomic_json

ROOT = Path("/work")
OUT = Path("/results")
REF = Path("docs/benchmark/phase_0_2")
CONFIG = json.loads((REF/"config.json").read_text())
MANIFEST = json.loads((REF/"manifest.json").read_text())["splits"]


def inputs(name):
    if name not in MANIFEST:
        MANIFEST.update(extended()["splits"])
    path = Path("data_artifacts/phase_0_2") / (name+".jsonl")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != MANIFEST[name]["sha256"]:
        raise ValueError(name)
    return [json.loads(line) for line in raw.splitlines()]


def history(name):
    return "history" if name == "normal" else name+"_history"


def extended():
    return json.loads((OUT/"extended/manifest.json").read_text())


def end(name):
    when = CONFIG.get(name+"_end") or extended()["workloads"][name]["end"]
    return datetime.fromisoformat(when) - timedelta(microseconds=1)


def fingerprint(path):
    h = hashlib.sha256()
    for p in sorted(path.rglob("*")):
        if p.is_file():
            h.update(str(p.relative_to(path)).encode())
            h.update(hashlib.sha256(p.read_bytes()).digest())
    return h.hexdigest()


def make(path, name, bootstrap=False):
    path.mkdir(parents=True, exist_ok=True)
    r = runtime.Runtime.__new__(runtime.Runtime)
    r.settings = dict(layout=2, run_id=name, topic=name, silver=str(path/"silver"),
                      artifacts=str(path/"artifacts"), state=str(path/"state.duckdb"),
                      stream=str(path/"stream.duckdb"), canonical=str(path/"canonical.duckdb"))
    r.home = path/"artifacts/a2"
    r.state = (BulkState if bootstrap else State)(r.settings["state"])
    r.stats = {}
    r.version = processing.version()
    r.annotations = processing.review_annotations()
    r.enrich = False
    r.batch_seconds = BATCH_SECONDS
    r.last_batch = time.monotonic() - BATCH_SECONDS
    r.heartbeat = lambda step, **kw: print(step, kw, flush=True)
    return r


def records(name, rows, offset):
    for i, row in enumerate(rows, offset):
        envelope = dict(article=row["article"], bronze_reference=row["id"])
        yield SimpleNamespace(topic=name, partition=0, offset=i, value=json.dumps(envelope).encode())


def prepare(name, resume=False):
    start = time.perf_counter()
    path = ROOT/name
    path.mkdir(exist_ok=resume)
    r = make(path, name, True)
    db = r.state.db
    info = dict(workload=name, version=r.version, annotations=len(r.annotations))
    offset = MANIFEST.get(history(name), {}).get("rows")
    if not offset:
        offset = extended()["splits"][history(name)]["rows"]
    phase = OUT / (name+"-preparation.json")
    if not resume:
        data = inputs(history(name))
        info["history"] = r.state.ingest(list(records(name, data, 0)))
        del data
        print(info)
        db.execute("""INSERT INTO processing_state(article_key,published_at,source)
            SELECT article_key,(payload->>'pub_date')::TIMESTAMPTZ,payload->>'source' FROM raw_articles""")
        boundary = end("normal") if name == "stress" else end(name)-timedelta(days=1)
        runtime.batch_changes = lambda rt: windows.batch_changes(rt, boundary)
        r.materialize()
        if name in ("high","extreme"):
            atomic_json(phase, dict(info, history_s=time.perf_counter()-start))
    else:
        saved = json.loads(phase.read_text())
        assert saved["version"] == r.version
        info.update(saved)
    assert not db.execute("SELECT count(*) FROM processing_state WHERE batch_dirty").fetchone()[0]
    assert db.execute("SELECT count(*) FROM kafka_messages").fetchone()[0] == offset
    delta = inputs(name)
    chunk = 512 if name in ("high","extreme") else len(delta)
    info["new"] = {}
    for i in range(0, len(delta), chunk):
        stats = State.ingest(r.state, list(records(name, delta[i:i+chunk], offset+i)))
        for k, v in stats.items():
            info["new"][k] = info["new"].get(k, 0)+v
    del delta
    print(info["new"])
    r.materialize(stream_only=True)
    dirty, stream, changed = db.execute("""SELECT count(*) FILTER(WHERE batch_dirty),
        count(*) FILTER(WHERE stream_dirty), count(DISTINCT article_key) FILTER(WHERE batch_dirty AND article_key IN
        (SELECT article_key FROM kafka_messages WHERE offset_id>=? AND status IN ('inserted','updated')))
        FROM processing_state""", [offset]).fetchone()
    if stream or not changed or info["history"]["quarantined"] or info["new"]["quarantined"]:
        raise ValueError((stream, changed, info))
    assert r.state.meta("revision") == r.state.meta("stream_revision") != r.state.meta("batch_revision")
    info["window_keys"] = db.execute("""SELECT count(*) FROM processing_state
        WHERE published_at BETWEEN ? AND ?""", [end(name)-timedelta(hours=72), end(name)]).fetchone()[0]
    if name in ("high", "extreme"):
        info["window_observations"] = extended()["workloads"][name]["observed_keys72"]
        assert info["window_keys"] > 12287
    db.close()
    info.update(dirty=dirty, new_keys=changed, sha256=fingerprint(path), seconds=time.perf_counter()-start)
    atomic_json(OUT/(name+".json"), info)
    print(info)


if __name__ == "__main__":
    for workload in sys.argv[1:]:
        prepare(workload.removeprefix("resume-"), workload.startswith("resume-"))
