"""P2 all-source raw Parquet round trip, independent of the A2 producer allowlist."""
from collections import Counter, defaultdict
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import shutil
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
import polars as pl
from a2.config import atomic_json
from experiment import current, digest, core_fingerprint
from legacy_bronze import Capture


def encode(value):
    return json.dumps(value, ensure_ascii=False, default=str, allow_nan=False).encode("utf8")


def inventory(root):
    found = {}
    for path in sorted(root.rglob("*")):
        if path.suffix.lower() != ".parquet" or not path.is_file():
            continue
        if path.is_symlink() or not path.resolve().is_relative_to(root):
            raise ValueError("Unexpected path outside Bronze")
        relative = path.relative_to(root)
        if relative.parts[0] == "english":
            kind = "/".join(relative.parts[:2])
        elif relative.parts[0] == "history_2026":
            kind = "history_2026/body" if path.name.startswith("body_accidents_") else "history_2026/archive"
        else:
            kind = "other_bronze"
        found[relative.as_posix()] = dict(kind=kind, sha256=digest(path), bytes=path.stat().st_size)
    return found


def audit(root, target, limit=10000):
    root, target = root.resolve(), target.resolve()
    if target.is_relative_to(root):
        raise ValueError("Output must be outside Bronze")
    files = inventory(root)
    if not files:
        raise ValueError("Empty Bronze inventory")
    target.mkdir(parents=True, exist_ok=False)
    capture = Capture(target, encode, limit)
    groups = defaultdict(Counter)
    metadata = {}
    for i, (name, spec) in enumerate(files.items()):
        if shutil.disk_usage(target).free < 8*1024**3:
            raise RuntimeError("Insufficient scratch space")
        raw = (root / name).read_bytes()
        if sha256(raw).hexdigest() != spec["sha256"]:
            raise ValueError("Source changed during read")
        frame = pl.read_parquet(BytesIO(raw))
        metadata[name] = dict(spec, rows=frame.height, schema=str(frame.schema))
        counter = groups[spec["kind"]]
        counter.update(files=1, rows=frame.height, bytes=len(raw), empty_files=int(frame.height == 0))
        for ordinal, article in enumerate(frame.iter_rows(named=True)):
            capture.send("offline", dict(bronze_reference=name, row=ordinal, bronze_sha256=spec["sha256"],
                                         article=article))
        if (i+1) % 250 == 0:
            print(f"Captured {i+1}/{len(files)} files", flush=True)
    capture.close(timeout=15)
    output = sha256()
    items = capture.replay()
    for name, spec in metadata.items():
        for ordinal in range(spec["rows"]):
            raw = next(items, None)
            if raw is None:
                raise ValueError("Missing raw record")
            row = json.loads(raw)
            if (row["row"], row["bronze_reference"], row["bronze_sha256"]) != (ordinal, name, spec["sha256"]):
                raise ValueError("Invalid provenance or ordering")
            output.update(raw + b"\n")
    if next(items, None) is not None or capture.sha.digest() != output.digest():
        raise ValueError("Round-trip mismatch")
    if inventory(root) != files:
        raise ValueError("Source inventory changed")
    atomic_json(target / "files.json", metadata)
    return dict(status="passed", groups=dict(groups), files=len(files), blocks=capture.blocks,
                rows=sum(c["rows"] for c in groups.values()), wire_sha256=output.hexdigest(),
                inventory_sha256=digest(target / "files.json"),
                scope="Every physical Bronze Parquet row serialized to JSON with default=str, including duplicates, "
                      "undated rows and body enrichments. No Kafka, source mapping, filtering or label counts.")


if __name__ == "__main__":
    exp = current(sys.argv[1]).resolve()
    pointer = ROOT / "data_artifacts/dashboard_current.json"
    before = digest(pointer)
    core = core_fingerprint()
    destination = exp / "bronze_inventory" / uuid4().hex
    result = audit(ROOT / "data/bronze", destination)
    assert core == core_fingerprint() and before == digest(pointer)
    result.update(core_sha256=core, business_source_unchanged=True, production_pointer_unchanged=True,
                  harness_sha256={name: digest(Path(__file__).with_name(name)) for name in
                                  ("bronze_inventory.py", "legacy_bronze.py", "raw_layout.py", "file_formats.py")})
    atomic_json(destination / "inventory.json", result)
