import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch, Mock

import requests

from scripts.phase1_hdfs import HDFS
from scripts.phase1_storage import Local, limits, selected, summary


class StorageTests(unittest.TestCase):
    def test_boundaries_and_source_counts(self):
        lo, hi = limits(4)
        self.assertEqual("2026-10-17T13:00:00.000000+00:00", lo)
        self.assertEqual("2026-10-14T17:00:00.000000+00:00", limits(72)[0])
        rows = [{"published_at": t, "article": {"source": "vnexpress"}} for t in (lo, hi, lo)]
        self.assertEqual(summary(selected(rows, lo, hi)), [("2026-10-17","vnexpress",2)])

    def test_local_does_not_overwrite(self):
        with TemporaryDirectory() as d:
            storage = Local(Path(d))
            storage.write("base/part", b"abc")
            self.assertEqual(storage.files(), ["base/part"])
            self.assertEqual(storage.read("base/part", 1), b"a")
            with self.assertRaises(FileExistsError):
                storage.write("base/part", b"other")
            self.assertEqual(storage.read("base/part"), b"abc")

    def test_replica_mismatch_is_fatal(self):
        store = HDFS.__new__(HDFS)
        store.rf = 2
        store.copies = lambda: [2]
        store.request = Mock()
        store.request.return_value.json.return_value = {
            "ContentSummary": {"length": 32, "spaceConsumed": 32}}
        with self.assertRaisesRegex(ValueError, "replica bytes"):
            store.replication({"base":32})

    def test_restart_even_if_fault_probe_fails(self):
        store = HDFS.__new__(HDFS)
        store.names = ["base"]
        store.request_location = lambda _: "http://testdn:9864/"
        store.ports = {"testdn":"9876"}
        victim = Mock()
        victim.ports = {"9864/tcp":[{"HostPort":"9876"}]}
        store.dns = [victim]
        store.map_ports = Mock()
        store.copies = Mock(side_effect=requests.ConnectionError)
        with patch("scripts.phase1_hdfs.live", side_effect=[0,1]):
            with self.assertRaises(requests.ConnectionError):
                store.fault({}, "parquet")
        victim.start.assert_called_once()
        store.map_ports.assert_called_once()
