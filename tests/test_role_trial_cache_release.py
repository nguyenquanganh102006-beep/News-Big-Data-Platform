import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
import test_role_evict_journal as fixtures
from artifact_io import export_evidence, hydrate_evidence
from experiment import digest
from restore_trial_cache import restore
from trial_cache_release import release, PROTECTED


class PrivateCache(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name).resolve()
        _,old,_ = fixtures.EvictJournal().fixture(root)
        source = root/"synthetic"/"trial"
        source.mkdir(parents=True)
        self.exp = root/"private"
        self.home = self.exp/"runs"/"trial"
        data = json.loads((old/"result.json").read_bytes())
        data["workload"]="W2-50000-s20261201-frozen-v1"
        (source/"result.json").write_text(json.dumps(data))
        self.files = ["journal.duckdb","provisional.duckdb",
                      "ui/dashboard_snapshots/a2_001/gold/streaming/provisional.duckdb",
                      "canonical.duckdb","silver/catalog.parquet"]
        for name in self.files:
            path = source/name
            path.parent.mkdir(parents=True,exist_ok=True)
            path.write_bytes(name.encode())
        meta = export_evidence(source,self.home)
        self.zip = self.exp/meta["archive_relative_to_experiment"]
        hydrate_evidence(self.home)
        proof = json.loads((old/"worker_validation.json").read_bytes())
        proof["scratch_release"]["archive_sha256"]=meta["sha256"]
        for row in proof["checks"]:
            name=row["report"]
            (self.home/name).write_bytes((old/name).read_bytes())
        (self.home/"worker_validation.json").write_text(json.dumps(proof))

    def test_dry_run(self):
        audit=release(self.exp,self.home,"core")
        self.assertEqual({r["file"] for r in audit["copies"]},set(self.files[:3]))
        self.assertTrue(all((self.home/f).exists() for f in self.files))

    def test_roundtrip(self):
        before=digest(self.zip)
        with patch("trial_cache_release.require_idle"),patch("trial_cache_release.core_fingerprint",return_value="core"):
            audit=release(self.exp,self.home,"core",True)
        self.assertEqual(audit["status"],"released")
        self.assertFalse((self.home/"artifact_hydrated.json").exists())
        self.assertTrue((self.home/audit["marker_backup"]).exists())
        self.assertEqual([f for f in self.files if (self.home/f).exists()],self.files[3:])
        with patch("restore_trial_cache.require_idle"):
            result=restore(self.exp,"trial","core")
        self.assertTrue(result["marker_restored"])
        self.assertEqual((self.home/"artifact_hydrated.json").read_bytes(),(self.home/audit["marker_backup"]).read_bytes())
        self.assertEqual(digest(self.zip),before)
        for name in self.files:
            self.assertEqual((self.home/name).read_bytes(),name.encode())

    def test_changed_copy(self):
        (self.home/"journal.duckdb").write_bytes(b"other")
        with self.assertRaises(ValueError):
            release(self.exp,self.home,"core")
        self.assertTrue((self.home/"artifact_hydrated.json").exists())

    def test_busy(self):
        with patch("trial_cache_release.require_idle",side_effect=RuntimeError("owner")):
            with self.assertRaisesRegex(RuntimeError,"owner"):
                release(self.exp,self.home,"core",True)
        self.assertTrue((self.home/"artifact_hydrated.json").exists())

    def test_protected(self):
        with self.assertRaisesRegex(ValueError,"Protected"):
            release(self.exp,self.exp/"runs"/PROTECTED,"core")
