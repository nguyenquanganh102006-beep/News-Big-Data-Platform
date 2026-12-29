"""Offline migration. Run again after interruption to finish pending renames."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import os
import hashlib
import argparse

from news_platform.common.bronze_layout import (
    describe,
    install,
    index_path,
    _absolute,
    _SHARD,
    metadata_path,
)
from news_platform.matching.locking import writer_lock


def migrate_metadata(root):
    """Move auxiliary state out of the raw ORC namespace without replacing checkpoints."""
    for folder in ("english", "history_2026"):
        for path in (root / folder).rglob("*.json"):
            if path.name.endswith(".manifest.json"):
                continue
            dest = metadata_path(path)
            if (
                path.resolve() != path
                or dest.resolve() != dest
                or dest.exists()
                or not dest.is_relative_to(
                    root.parent.parent / "data_artifacts" / "bronze_metadata"
                )
            ):
                raise ValueError(path)
            dest.parent.mkdir(parents=True, exist_ok=True)
            path.rename(dest)


def migrate(data, verify=False):
    data = data.resolve()
    root = data / "bronze"
    if data.name != "data" or root.resolve(strict=True) != root:
        raise ValueError(root)
    index = index_path(root)
    with writer_lock(index), ThreadPoolExecutor(max_workers=10) as pool:
        known = {}
        if index.exists():
            for line in index.read_text("utf8").splitlines():
                row = json.loads(line)
                if row["path"] in known and row != known[row["path"]]:
                    raise ValueError(f"Conflicting Bronze records: {row['path']}")
                known[row["path"]] = row

        def check(row):
            dest = _absolute(root, row["path"])
            if verify:
                if (
                    json.loads(dest.with_suffix(".manifest.json").read_text("utf8")) != row
                    or hashlib.sha256(dest.read_bytes()).hexdigest() != row["sha256"]
                ):
                    raise ValueError(dest)
            elif not dest.exists() or not dest.with_suffix(".manifest.json").exists():
                install(root, row)

        for _ in pool.map(check, known.values()):
            pass
        expected = {}
        old = index.parent / "orc_migration/manifest.jsonl"
        if old.exists():
            with old.open(encoding="utf8") as f:
                for row in map(json.loads, f):
                    if row["target"].startswith("data/bronze/"):
                        expected[row["target"]] = row["target_sha256"]
        sources = []
        physical = set()
        manifests = set()
        for base, dirs, names in os.walk(root):
            folder = Path(base)
            if folder.resolve() != folder:
                raise ValueError(folder)
            for name in names:
                if name.endswith(".manifest.json"):
                    manifests.add((folder / name).relative_to(data.parent).as_posix())
                if name.endswith(".orc"):
                    p = folder / name
                    if _SHARD.fullmatch(name) and folder.parent == root:
                        physical.add(p.relative_to(data.parent).as_posix())
                    else:
                        sources.append(p)
        if physical != set(known):
            raise ValueError("Unindexed shard or missing capture")
        if verify and manifests != {
            path.removesuffix(".orc") + ".manifest.json" for path in physical
        }:
            raise ValueError("Orphaned or missing Bronze manifest")
        if verify and sources:
            raise ValueError("Unmigrated files")

        def prepare(p):
            if p.is_symlink():
                raise ValueError(p)
            return describe(root, p, expected.get(p.relative_to(data.parent).as_posix()))

        if not verify:
            migrate_metadata(root)
            for folder in (
                "silver/stream",
                "silver/batch",
                "compact/silver/stream",
                "compact/silver/batch",
                "gold/snapshots",
                "backups/gold/v1",
                "flink/checkpoints",
            ):
                (data / folder).mkdir(parents=True, exist_ok=True)
            with index.open("a", encoding="utf8") as f:
                for i in range(0, len(sources), 512):
                    rows = list(pool.map(prepare, sources[i : i + 512]))
                    for row in rows:
                        if row["path"] not in known:
                            print(json.dumps(row), file=f)
                            known[row["path"]] = row
                    f.flush()
                    os.fsync(f.fileno())
                    list(pool.map(lambda row: install(root, row), rows))
                    print(len(known), len(sources), "files", flush=True)
            for base, dirs, files in os.walk(root, topdown=False):
                p = Path(base)
                if p != root and not any(p.iterdir()):
                    p.rmdir()
        actual = {(r["original_path"], r["sha256"]) for r in known.values()}
        if not set(expected.items()) <= actual:
            raise ValueError("Missing historical files")
        print(
            "Verified" if verify else "Published",
            len(known),
            "files",
            sum(r["rows"] for r in known.values()),
            "rows",
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    migrate(Path("data"), args.verify)
