import json
from types import SimpleNamespace
import unittest

from news_platform.storage.compact import (
    compact_partition,
    maintain_day,
    read_partition,
    sweep_staging,
)
from news_platform.storage.medallion import Medallion, json_bytes


DAY = "2026-12-01"
HOUR = DAY + "/05"
STREAM = "silver/stream"


class MemoryFiles:
    user = "root"

    def __init__(self):
        self.data = {}
        self.reads = []
        self.fail_commit = False
        self.entries = {}
        self.deleted = []

    def publish(self, key, data):
        if self.fail_commit and key.startswith("compact/") and key.endswith(".manifest.json"):
            raise OSError("crash before manifest")
        if self.data.setdefault(key, data) != data:
            raise ValueError("Immutable file changed")

    def files(self, folder):
        return sorted(k for k in self.data if k.startswith(folder + "/"))

    def read(self, key):
        self.reads.append(key)
        if key not in self.data:
            raise FileNotFoundError(key)
        return self.data[key]

    def _ls(self, folder):
        return self.entries.get(folder, [])

    def _request(self, method, operation, key, **params):
        parent, _, name = key.rpartition("/")
        row = next(x for x in self.entries[parent] if x["pathSuffix"] == name)
        if (method, operation) == ("GET", "GETFILESTATUS"):
            return SimpleNamespace(json=lambda: {"FileStatus": {**row, **row.get("changed", {})}})
        if (method, operation, params) == ("DELETE", "DELETE", {"recursive": "false"}):
            self.deleted.append(key)
            return SimpleNamespace(json=lambda: {"boolean": True})
        raise AssertionError("Unexpected file operation")


class CompactionTest(unittest.TestCase):
    def setUp(self):
        self.hdfs = MemoryFiles()
        self.store = Medallion(self.hdfs)

    def publish(self, start=0, count=3, layer=STREAM, partition=HOUR):
        for i in range(start, start + count):
            self.store.publish(
                layer,
                partition,
                str(i),
                [
                    {"article_key": str(i), "input_fingerprint": "v1", "bronze_reference": "a#0"},
                    {"article_key": str(i), "input_fingerprint": "v2", "injuries": None},
                ],
            )

    def ordinary(self):
        return [(p, m, self.store.rows(m)) for p, m in self.store.manifests(STREAM, HOUR)]

    def test_preserves_original_lineage_order_and_late_delta(self):
        self.publish()
        expected = self.ordinary()
        originals = self.hdfs.data.copy()
        report = compact_partition(self.store, STREAM, HOUR, min_shards=3)
        self.assertEqual(len(report["views"]), 1)
        manifest = json.loads(self.hdfs.data[report["views"][0]])
        self.assertEqual([x["path"] for x in manifest["sources"]], [p for p, _, _ in expected])
        self.hdfs.reads.clear()
        self.assertEqual(list(read_partition(self.store, STREAM, HOUR)), expected)
        self.assertEqual([k for k in self.hdfs.reads if k.endswith(".orc")], [manifest["path"]])
        self.publish(start=3, count=1)
        self.assertEqual(
            compact_partition(self.store, STREAM, HOUR, min_shards=3)["newly_covered"], 0
        )
        self.assertEqual(list(read_partition(self.store, STREAM, HOUR)), self.ordinary())
        self.publish(start=4, count=2)
        delta = compact_partition(self.store, STREAM, HOUR, min_shards=3)
        self.assertEqual((delta["already_covered"], delta["newly_covered"]), (3, 3))
        self.assertEqual(list(read_partition(self.store, STREAM, HOUR)), self.ordinary())
        for key, data in originals.items():
            self.assertEqual(data, self.hdfs.data[key])

    def test_crash_then_retry_compact_blob_corruption_and_source_change(self):
        self.publish()
        expected = self.ordinary()
        self.hdfs.fail_commit = True
        with self.assertRaises(OSError):
            compact_partition(self.store, STREAM, HOUR, min_shards=2)
        self.assertEqual(list(read_partition(self.store, STREAM, HOUR)), expected)
        self.hdfs.fail_commit = False
        (key,) = compact_partition(self.store, STREAM, HOUR, min_shards=2)["views"]
        path = json.loads(self.hdfs.data[key])["path"]
        original = self.hdfs.data[path]
        self.hdfs.data[path] = b"corrupt"
        with self.assertLogs("news_platform.storage.compact", level="WARNING"):
            self.assertEqual(list(read_partition(self.store, STREAM, HOUR)), expected)
        self.hdfs.data[path] = original
        source, manifest, _ = expected[0]
        self.hdfs.data[source] = json_bytes(dict(manifest, observation="changed"))
        self.hdfs.reads.clear()
        with self.assertLogs("news_platform.storage.compact", level="WARNING"):
            self.assertEqual(list(read_partition(self.store, STREAM, HOUR)), self.ordinary())
        self.assertNotIn(path, self.hdfs.reads)
        del self.hdfs.data[source]
        with self.assertLogs("news_platform.storage.compact", level="WARNING"):
            self.assertEqual(list(read_partition(self.store, STREAM, HOUR)), self.ordinary())

    def test_daily_and_hourly_bounded_compaction(self):
        self.publish(count=4)
        self.publish(count=4, layer="silver/batch", partition=DAY)
        self.hdfs.entries[f"{STREAM}/{DAY}"] = [dict(type="DIRECTORY", pathSuffix="05")]
        results = maintain_day(self.store, DAY, min_shards=2, max_rows=4)
        self.assertEqual([len(r["views"]) for r in results], [2, 2])
        self.assertEqual(
            sum(len(rows) for _, _, rows in read_partition(self.store, "silver/batch", DAY)), 8
        )
        self.assertEqual([r["views"] for r in maintain_day(self.store, DAY)], [[], []])

    def test_unknown_date_is_only_a_bronze_staging_folder(self):
        report = sweep_staging(self.store, "bronze", "unknown-date")
        self.assertEqual(report["candidates"], [])
        for layer in (STREAM, "silver/batch"):
            with self.assertRaises(ValueError):
                sweep_staging(self.store, layer, "unknown-date")
        with self.assertRaises(ValueError):
            compact_partition(self.store, "bronze", "unknown-date")

    def test_age_ownership_and_identity_guards(self):
        folder = f"{STREAM}/{HOUR}"

        def file(index, **changes):
            return {
                **dict(
                    type="FILE",
                    pathSuffix=f".staging-{index:032x}",
                    owner="root",
                    length=99,
                    modificationTime=1,
                    fileId=index,
                ),
                **changes,
            }

        entries = self.hdfs.entries[folder] = [
            file(1),
            file(2, changed={"fileId": 6}),
            file(3, owner="other"),
            file(4, modificationTime=10**15),
            file(5, type="DIRECTORY"),
            file(6, pathSuffix="old.orc"),
            file(7, pathSuffix="../.staging-" + "a" * 32),
        ]
        self.assertEqual(len(sweep_staging(self.store, STREAM, HOUR)["candidates"]), 2)
        self.assertEqual(self.hdfs.deleted, [])
        result = sweep_staging(self.store, STREAM, HOUR, execute=True)
        self.assertEqual(self.hdfs.deleted, [folder + "/" + entries[0]["pathSuffix"]])
        self.assertEqual(len(result["changed"]), 1)
        with self.assertRaises(ValueError):
            sweep_staging(self.store, STREAM, HOUR, min_age_seconds=0, execute=True)
        for layer, partition in [("gold", DAY), (STREAM, DAY + "/24"), ("bronze", DAY + "/..")]:
            with self.assertRaises(ValueError):
                sweep_staging(self.store, layer, partition, execute=True)
