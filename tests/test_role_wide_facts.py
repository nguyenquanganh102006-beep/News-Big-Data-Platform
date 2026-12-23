import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from wide_facts import project, sizes, verify
from wide_probe import crash, recovery
from serving_cassandra import CassandraStore
from serving_hbase import bounds, create_table, wait_table


class HBaseStartup(unittest.TestCase):
    @patch("serving_hbase.time.sleep")
    def test_reopen_waits_for_meta_and_user_table(self, sleep):
        from unittest.mock import Mock
        admin = Mock()
        admin.isTableAvailable.side_effect = [RuntimeError("NotServingRegionException: hbase:meta"), False, True]
        wait_table(admin, "facts")
        self.assertEqual(sleep.call_count, 2)
        admin.isTableAvailable.side_effect = RuntimeError("permission denied")
        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            wait_table(admin, "facts")

    @patch("serving_hbase.time.sleep")
    def test_wait_only_for_master_initialization(self, sleep):
        from unittest.mock import Mock
        admin = Mock()
        admin.createTable.side_effect = [RuntimeError("PleaseHoldException: Master is initializing"), None]
        create_table(admin, "fixture")
        sleep.assert_called_once_with(2)
        admin.createTable.side_effect = RuntimeError("invalid descriptor")
        with self.assertRaisesRegex(RuntimeError, "invalid descriptor"):
            create_table(admin, "fixture")
        sleep.assert_called_once_with(2)


class TestStore:
    def __init__(self):
        self.meta, self.rows = {}, {}

    def get(self, name):
        return self.meta.get(name)

    def cas(self, name, expected, body):
        if self.get(name) != expected:
            return False
        self.meta[name] = body
        return True

    def write(self, table, generation, rows):
        for pk, sk, value in rows:
            self.rows.setdefault((table, generation, pk), {})[sk] = value

    def read(self, table, generation, pk):
        return sorted(self.rows.get((table, generation, pk), {}).items())

    def count(self, table, generation):
        return sum(len(values) for (t, g, _), values in self.rows.items() if (t, g) == (table, generation))


class WideTests(unittest.TestCase):
    def test_staged_update_and_reader(self):
        with tempfile.TemporaryDirectory() as root:
            home = Path(root)
            store = TestStore()
            with patch("wide_probe.os._exit", side_effect=SystemExit(73)), self.assertRaises(SystemExit) as exc:
                crash(store, home)
            self.assertEqual(exc.exception.code, 73)
            pointer = json.loads(recovery(store, home))
            self.assertEqual(pointer["version"], 2)
            generation = pointer["generation"]
            manifest, data = project(home / "v2")
            self.assertIn(('["2026-03-01"]', "event-a", "[1,2,2]"), data["events_by_day"])
            self.assertIn(('[null]', "event-b", "[0,null,1]"), data["events_by_day"])
            self.assertEqual(sizes(data)["counts"]["articles_by_event"], 3)
            self.assertGreater(sizes(data)["row_amplification"], 1)
            extra = ("reviews_by_status", generation, '["unexpected"]')
            store.rows[extra] = {"other": "test"}
            with self.assertRaisesRegex(ValueError, "additional partition"):
                verify(store, generation, manifest, data, home / "v2.duckdb")
            del store.rows[extra]
            del store.rows[("reviews_by_status", generation, '["resolved"]')]
            with self.assertRaisesRegex(ValueError, "Partition mismatch"):
                verify(store, generation, manifest, data, home / "v2.duckdb")

    def test_invalid_keyspace(self):
        with self.assertRaises(ValueError):
            CassandraStore("app")

    def test_hbase_partition_boundaries(self):
        gen = "a"*32
        start, end = bounds(gen, "Hà Nội")
        self.assertTrue(start < start + b"event" < end)
        self.assertGreater(bounds(gen, "Hà Nội 2")[0], end)
        with self.assertRaises(ValueError):
            bounds(gen, "a\0b")
