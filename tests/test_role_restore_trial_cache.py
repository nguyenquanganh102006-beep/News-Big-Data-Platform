from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
import test_role_evict_journal as fixtures
from restore_trial_cache import restore, extract_member
from experiment import digest
from space_forecast import project


class Recovery(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.exp, self.home, self.zip = fixtures.EvictJournal().fixture(self.root)

    def test_rehearsal_byte_identical(self):
        out = self.root/"rehearsal"
        report = restore(self.exp,"trial","core",destination=out)
        self.assertEqual(set(report["restored"]),{"canonical.duckdb","journal.duckdb"})
        for name, sha in report["restored"].items():
            self.assertEqual(digest(out/name),sha)
            self.assertEqual(digest(self.home/name),sha)
        self.assertEqual(digest(self.zip),report["archive_sha256"])
        self.assertFalse((out/"result.json").exists())

    def test_restore_only_missing(self):
        journal = self.home/"journal.duckdb"
        original = digest(journal)
        journal.unlink()
        gold = self.home/"canonical.duckdb"
        gold.write_bytes(b"must not overwrite")
        with patch("restore_trial_cache.require_idle") as idle:
            result = restore(self.exp,"trial","core")
            idle.assert_called_once_with(self.exp)
            self.assertEqual(result["restored"],{"journal.duckdb":original})
            self.assertEqual(restore(self.exp,"trial","core")["restored"],{})
        self.assertEqual(gold.read_bytes(),b"must not overwrite")

    def test_wrong_hash_does_not_publish(self):
        with ZipFile(self.zip) as z:
            with self.assertRaises(ValueError):
                extract_member(z,"journal.duckdb",self.root/"copy","invalid")
        self.assertFalse((self.root/"copy").exists())
        self.assertFalse(list(self.root.glob(".restore-*")))

    def test_archive_changed(self):
        with self.zip.open("ab") as stream:
            stream.write(b"x")
        with self.assertRaisesRegex(ValueError,"integrity"):
            restore(self.exp,"trial","core",destination=self.root/"out")

    def test_existing_file_protected(self):
        with ZipFile(self.zip) as z:
            with self.assertRaises(FileExistsError):
                extract_member(z,"journal.duckdb",self.home/"canonical.duckdb")
        self.assertEqual((self.home/"canonical.duckdb").read_bytes(),b"gold must remain")

    def test_forecast_checks_before_each_trial(self):
        rows = project(20,[("first",3,10,5),("second",2,10,5)])
        self.assertEqual([r["estimated_starts_before_guard"] for r in rows],[3,0])
        self.assertEqual(rows[1]["estimated_additional_bytes_needed"],10)
