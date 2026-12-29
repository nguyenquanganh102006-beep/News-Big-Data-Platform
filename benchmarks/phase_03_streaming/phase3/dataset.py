"""Lock causal Phase 3 input slices from Phase 2. Never emit Silver payloads."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path

import duckdb


ROOT = Path("/app/data_artifacts/phase_0_2")
BASE = Path("/base/extreme/silver/stream")
# Pin these independently of the writable test volume. Same bytes as Phase 2.
HASHES = {
    "extreme_history": "ea0bdcefacf803ff580563cbf732276bedb15626c23838238be988982bd5f27c",
    "extreme": "1776b9df9fa5deb4bbdfd3ea901d435ba0ec1641cf525a5c8ea3962b7aea4d61",
}


def encode(data):
    return (json.dumps(data, ensure_ascii=False, allow_nan=False, sort_keys=True,
                       separators=(",", ":")) + "\n").encode()


def select():
    with duckdb.connect() as db:
        db.execute("SET threads=2; SET TimeZone='UTC'")
        labels = db.execute(f"""SELECT article_key,published_at,accident_label
            FROM read_parquet('{BASE}/*.parquet',union_by_name=true)
            ORDER BY published_at,article_key""").fetchall()
    accidents = [(key, stamp) for key, stamp, label in labels if label == "accident"]
    if len(accidents) != 986 or len(set(k for k, _ in accidents)) != len(accidents):
        raise ValueError("Unexpected Phase 2 accident population")
    stream_start = accidents[886][1]
    negative = [(key, stamp) for key, stamp, label in labels
                if label == "not_accident" and stamp >= stream_start][:10]
    wanted = dict(history=accidents[86:886], stream=accidents[886:986],
                  pilot=accidents[66:86], controls=negative)
    keys = {k: stamp for group in wanted.values() for k, stamp in group}
    first = {}
    for part, expected in HASHES.items():
        h = sha256()
        with (ROOT/(part+".jsonl")).open("rb") as f:
            for line in f:
                h.update(line)
                row = json.loads(line)
                key = row["article_key"]
                if key in keys and key not in first and datetime.fromisoformat(row["published_at"]) == keys[key]:
                    first[key] = row
        if h.hexdigest() != expected:
            raise ValueError("Phase 2 input checksum failed " + part)
    missing = set(keys)-set(first)
    if missing or len(keys) != 930:
        raise ValueError(f"Unexpected key selection, {len(missing)} missing publication matches")
    return {name: [first[k] for k, _ in group] for name, group in wanted.items()}


def main(path=Path("/work/corpus.json")):
    corpus = select()
    payload = encode(corpus)
    if path.exists() and path.read_bytes() != payload:
        raise FileExistsError("existing corpus differs from Phase 3 input")
    if not path.exists():
        tmp = path.with_suffix(".partial")
        tmp.write_bytes(payload)
        tmp.replace(path)
    print(json.dumps(dict(bytes=len(payload), sha256=sha256(payload).hexdigest(),
                          groups={k: len(v) for k, v in corpus.items()})))


if __name__ == "__main__":
    main()
