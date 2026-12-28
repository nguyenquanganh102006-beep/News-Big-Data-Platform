"""Faults are confined to temporary databases and in-memory storage."""
import errno
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from phase7.analytics import Projection
from phase7.storage import Medallion
from phase7.test_analytics import TIME, change, event
from phase7.test_stream import MemoryFiles, article


class RecoveryTests(unittest.TestCase):
    def test_manifest_interruption_preserves_invisibility_and_replay(self):
        for fault in (OSError(errno.ENOSPC, "no space"), MemoryError()):
            files = MemoryFiles()
            storage = Medallion(files)
            publish = files.publish

            def fail_manifest(key, payload):
                if key.endswith(".manifest.json"):
                    raise fault
                publish(key, payload)

            params = ("bronze", "2026-06-14", "one", [article()])
            with patch.object(files, "publish", fail_manifest), self.assertRaises(type(fault)):
                storage.publish(*params)
            self.assertEqual(list(storage.manifests("bronze")), [])
            self.assertEqual(len(files.data), 1)
            self.assertEqual(storage.publish(*params), storage.publish(*params))
            (_, manifest), = storage.manifests("bronze")
            self.assertEqual(storage.rows(manifest), [article()])

    def test_projection_process_exit_before_and_after_commit(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "projection.duckdb"
            view = Projection(path)
            view.rebuild(0, {"events": [event("e", 1)]}, TIME)
            view.close()
            for expected in (0, 1):
                result = subprocess.run([sys.executable, "-c", """
import os, sys
from phase7.analytics import Projection
from phase7.test_analytics import change, event
view = Projection(sys.argv[1])
if sys.argv[2] == '0':
    def crash(*args):
        os._exit(75)
    view._publish = crash
view.apply_revision(change(1, "correct", {"events": [event("e", 2)]}))
os._exit(76)
""", str(path), str(expected)], timeout=90)
                self.assertEqual(result.returncode, 75 + expected)
                view = Projection(path)
                try:
                    self.assertEqual(view.revision, expected)
                    self.assertEqual(view.read_table("events")["total_fatalities"].item(), 1 + expected)
                    if expected:
                        self.assertFalse(view.apply_revision(change(1, "correct", {"events": [event("e", 2)]})))
                finally:
                    view.close()
