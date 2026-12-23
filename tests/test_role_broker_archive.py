from pathlib import Path
import json
import sys
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from broker_archive import compact_copy, export_live
from artifact_io import hydrate_evidence, sha256


class Archive(unittest.TestCase):
    def test_archive_preserves_current_and_history(self):
        with TemporaryDirectory() as root:
            work = Path(root) / "work" / "trial"
            target = Path(root) / "exp/runs/trial"
            for name in ("old", "new"):
                folder = work / "ui/dashboard_snapshots" / name
                folder.mkdir(parents=True)
                (folder / "raw.bin").write_bytes(name.encode())
            pointer = work / "ui/dashboard_current.json"
            pointer.write_text(json.dumps({"path": "dashboard_snapshots/new"}))
            (work / "result.json").write_text("{}")
            report = export_live(work, target)
            self.assertEqual(sha256(work.with_suffix(".evidence.zip")), report["sha256"])
            self.assertTrue(hydrate_evidence(target))
            self.assertEqual((target / "ui/dashboard_snapshots/new/raw.bin").read_bytes(), b"new")
            previous = "ui/dashboard_snapshots/old/raw.bin"
            self.assertTrue((work / previous).is_file())
            self.assertFalse((target / previous).exists())
            with ZipFile(target / "previous_publications.zip") as archive:
                self.assertEqual(archive.read(previous), b"old")
            pointer.write_text(json.dumps({"path": "../other"}))
            with self.assertRaises(ValueError):
                compact_copy(work, Path(root) / "bad")
