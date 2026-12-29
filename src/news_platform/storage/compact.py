"""Optional immutable Silver read views. Never replace a published source shard.

Use compact_partition after reconciliation. read_partition returns the same
source path, manifest and rows in the same order as the ordinary full scan.
Point lookups, crash recovery and the original manifest index remain valid.
Staging deletion is a separate, explicit maintenance operation.
"""

import argparse
from datetime import date
from functools import lru_cache
import json
import logging
import re
import time

import requests

from news_platform.storage import orc_v2 as orc_v2
from news_platform.storage.medallion import Medallion, digest, json_bytes


_SHARD = re.compile(r"[a-f0-9]{64}\.manifest\.json")
_STAGING = re.compile(r"\.staging-[a-f0-9]{32}")
_SILVER = ("silver/stream", "silver/batch")
_LOG = logging.getLogger(__name__)


def _folder(layer, partition, *, staging=False):
    if layer not in _SILVER and not (staging and layer == "bronze"):
        raise ValueError("Unsupported maintenance layer")
    if layer == "bronze" and partition == "unknown-date":
        return "bronze/unknown-date"
    day, _, hour = partition.partition("/")
    if date.fromisoformat(day).isoformat() != day:
        raise ValueError("Expected YYYY-MM-DD")
    if layer == "silver/stream":
        if not re.fullmatch(r"(?:[01]\d|2[0-3])", hour):
            raise ValueError("Expected UTC hour partition")
    elif day != partition:
        raise ValueError("Expected UTC day partition")
    return f"{layer}/{partition}"


def _source(path, manifest):
    return {
        "path": path,
        "manifest_sha256": digest(json_bytes(manifest)),
        "sha256": manifest["sha256"],
        "rows": manifest["rows"],
    }


def _index(storage, layer, partition):
    folder = _folder(layer, partition)
    source = {}
    for path, manifest in storage.manifests(layer, partition):
        if (
            path.rpartition("/")[0] != folder
            or not _SHARD.fullmatch(path.split("/")[-1])
            or path in source
            or type(manifest["rows"]) is not int
            or manifest["rows"] < 1
        ):
            raise ValueError("Unexpected source manifest")
        source[path] = manifest
    view = "compact/" + folder
    bundles, covered = {}, {}
    for path in sorted(storage.hdfs.files(view)):
        if path.rpartition("/")[0] != view or not _SHARD.fullmatch(path.split("/")[-1]):
            continue
        try:
            raw = storage.hdfs.read(path)
            if path != f"{view}/{digest(raw)}.manifest.json":
                raise ValueError("Invalid compact manifest checksum")
            bundle = json.loads(raw)
            if (
                bundle["schema_version"] != orc_v2.VERSION
                or bundle["format"] != "orc+snappy"
                or bundle["layer"] != layer
                or bundle["partition"] != partition
                or not re.fullmatch("[a-f0-9]{64}", bundle["sha256"])
                or bundle["path"] != f"{view}/{bundle['sha256']}.orc"
            ):
                raise ValueError("Invalid compact metadata")
            paths = [item["path"] for item in bundle["sources"]]
            if len(paths) < 2 or len(set(paths)) != len(paths) or covered.keys() & set(paths):
                continue  # concurrent compactors may publish overlapping groups
            if bundle["sources"] != [_source(key, source[key]) for key in paths]:
                raise ValueError("Stale source manifests")
            if sum(source[key]["rows"] for key in paths) != bundle["rows"]:
                raise ValueError("Invalid compact row count")
        except (KeyError, TypeError, ValueError, requests.RequestException, OSError):
            _LOG.warning("Ignoring unusable compact manifest %s", path)
            continue
        bundles[path] = bundle
        covered.update(dict.fromkeys(paths, path))
    return source, bundles, covered


def read_partition(storage, layer, partition):
    """Scan a frozen manifest set. Original shards cover late and invalid groups."""
    source, bundles, covered = _index(storage, layer, partition)

    @lru_cache(maxsize=2)
    def load(path):
        bundle = bundles[path]
        try:
            data = storage.hdfs.read(bundle["path"])
            if digest(data) != bundle["sha256"]:
                raise ValueError("Invalid compact ORC checksum")
            values = orc_v2.decode(layer, data)
            if (
                len(values) != bundle["rows"]
                or digest(json_bytes(values)) != bundle["logical_sha256"]
            ):
                raise ValueError("Invalid compact content")
            parts, start = {}, 0
            for item in bundle["sources"]:
                end = start + item["rows"]
                parts[item["path"]] = values[start:end]
                start = end
            return parts
        except (KeyError, ValueError, TypeError, OSError, requests.RequestException):
            _LOG.warning("Falling back to original shards for %s", path)
            return {}

    try:
        for key, manifest in source.items():
            values = load(covered[key]).get(key) if key in covered else None
            yield key, manifest, storage.rows(manifest) if values is None else values
    finally:
        load.cache_clear()


def compact_partition(
    storage, layer, partition, *, min_shards=8, max_shards=128, max_rows=2048, max_bytes=8 << 20
):
    """Bundle small shards by count, rows and uncompressed logical JSON size."""
    if not 2 <= min_shards <= max_shards or min(max_rows, max_bytes) <= 0:
        raise ValueError("Invalid compaction limits")
    source, _, covered = _index(storage, layer, partition)
    folder = f"compact/{layer}/{partition}"
    new = [p for p, m in source.items() if p not in covered and m["rows"] <= max_rows]
    report = {
        "layer": layer,
        "partition": partition,
        "original_shards": len(source),
        "already_covered": len(covered),
        "newly_covered": 0,
        "views": [],
    }

    def publish(paths, values):
        if len(paths) < min_shards:
            return
        data = orc_v2.encode(layer, values)
        checksum = digest(data)
        key = f"{folder}/{checksum}.orc"
        payload = json_bytes(
            {
                "schema_version": orc_v2.VERSION,
                "format": "orc+snappy",
                "layer": layer,
                "partition": partition,
                "path": key,
                "sha256": checksum,
                "rows": len(values),
                "logical_sha256": digest(json_bytes(values)),
                "sources": [_source(p, source[p]) for p in paths],
            }
        )
        manifest = f"{folder}/{digest(payload)}.manifest.json"
        storage.hdfs.publish(key, data)
        storage.hdfs.publish(manifest, payload)  # atomic rename exposes the whole group
        report["views"].append(manifest)
        report["newly_covered"] += len(paths)

    if len(new) >= min_shards:
        paths, values, size = [], [], 2
        for key in new:
            rows = storage.rows(source[key])
            extra = len(json_bytes(rows)) - 1
            if extra + 1 > max_bytes:
                continue
            if (
                len(paths) >= max_shards
                or len(values) + len(rows) > max_rows
                or size + extra > max_bytes
            ):
                publish(paths, values)
                paths, values, size = [], [], 2
            paths.append(key)
            values.extend(rows)
            size += extra
        publish(paths, values)
    return report


def maintain_day(storage, day, **limits):
    """Call after a UTC daily reconciliation or for a specific backfilled day."""
    reports = [compact_partition(storage, "silver/batch", day, **limits)]
    for entry in storage.hdfs._ls(f"silver/stream/{day}"):
        hour = entry["pathSuffix"]
        if entry["type"] == "DIRECTORY" and re.fullmatch(r"(?:[01]\d|2[0-3])", hour):
            reports.append(compact_partition(storage, "silver/stream", f"{day}/{hour}", **limits))
    return reports


def sweep_staging(storage, layer, partition, *, min_age_seconds=86400, execute=False):
    """List orphan candidates, or remove old staging files during a writer pause.

    Only exact UUID staging files owned by the WebHDFS identity qualify. Require
    unchanged inode, size and mtime immediately before non-recursive deletion.
    No timestamp can prove a writer is dead, so execution is never scheduled.
    """
    if type(min_age_seconds) is not int or min_age_seconds < 3600:
        raise ValueError("Staging files must be at least one hour old")
    folder = _folder(layer, partition, staging=True)
    folders = [folder, "compact/" + folder] if layer in _SILVER else [folder]
    hdfs = storage.hdfs
    cutoff = int((time.time() - min_age_seconds) * 1000)
    report = {"candidates": [], "removed": [], "changed": []}
    for parent in folders:
        for entry in hdfs._ls(parent):
            name = entry["pathSuffix"]
            if (
                not _STAGING.fullmatch(name)
                or entry["type"] != "FILE"
                or entry.get("owner") != hdfs.user
                or entry.get("fileId") is None
                or not 0 < entry["modificationTime"] <= cutoff
            ):
                continue
            key = f"{parent}/{name}"
            report["candidates"].append(key)
            if not execute:
                continue
            try:
                current = hdfs._request("GET", "GETFILESTATUS", key).json()["FileStatus"]
                fields = ("type", "owner", "fileId", "modificationTime", "length")
                if any(current[k] != entry[k] for k in fields):
                    report["changed"].append(key)
                    continue
                deleted = hdfs._request("DELETE", "DELETE", key, recursive="false").json()[
                    "boolean"
                ]
                report["removed" if deleted else "changed"].append(key)
            except requests.HTTPError as exc:
                if exc.response is None or exc.response.status_code != 404:
                    raise
                report["changed"].append(key)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("layer", choices=(*_SILVER, "bronze"))
    parser.add_argument("partition")
    parser.add_argument("--compact", action="store_true", help="Publish immutable read views")
    parser.add_argument(
        "--remove-staging", action="store_true", help="Only while writers are paused"
    )
    args = parser.parse_args()
    medallion = Medallion()
    if args.compact:
        print(json.dumps(compact_partition(medallion, args.layer, args.partition)))
    print(
        json.dumps(
            sweep_staging(medallion, args.layer, args.partition, execute=args.remove_staging)
        )
    )
