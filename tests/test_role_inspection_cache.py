import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
import inspection_cache as cache


class InspectionCache(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.exp=Path(tmp.name).resolve()
        self.home=self.exp/"runs/trial"
        self.home.mkdir(parents=True)
        self.path=self.exp/"serving_checks/trial/gold/streaming/provisional.duckdb"
        self.path.parent.mkdir(parents=True)
        self.path.write_bytes(b"original")
        (self.home/"result.json").write_text(json.dumps(dict(workload="W2-50000-s20261201-frozen-v1")))
        (self.home/"geography_serving_probe.json").write_text(json.dumps(dict(
            inspection_alias_relative_to_experiment="serving_checks/trial",source_copy_verified=True)))
        self.archive=self.exp/"archive.zip"
        with ZipFile(self.archive,"w") as out:
            out.writestr("ui/dashboard_current.json",json.dumps(dict(run_id="trial",path="dashboard_snapshots/v1")))
            out.writestr("ui/dashboard_snapshots/v1/gold/streaming/provisional.duckdb",b"original")
        for name,value in dict(archive_for=(self.archive,dict(sha256=cache.digest(self.archive))),
                               require_idle=None,allocated_bytes=8,core_fingerprint="core").items():
            p=patch.object(cache,name,return_value=value)
            p.start()
            self.addCleanup(p.stop)

    def test_roundtrip(self):
        self.assertEqual(cache.inspect(self.exp,"trial","core")["status"],"verified")
        with self.assertRaises(FileExistsError):
            cache.inspect(self.exp,"trial","core","restore")
        cache.inspect(self.exp,"trial","core","release")
        self.assertFalse(self.path.exists())
        cache.inspect(self.exp,"trial","core","restore")
        self.assertEqual(self.path.read_bytes(),b"original")

    def test_w2_10k_requires_exact_workload_and_archive_bytes(self):
        result = self.home/"result.json"
        result.write_text(json.dumps(dict(workload="W1-10000-s20261201-frozen-v1")))
        with self.assertRaisesRegex(ValueError,"ineligible"):
            cache.inspect(self.exp,"trial","core","release")
        result.write_text(json.dumps(dict(workload="W2-10000-s20261201-frozen-v1")))
        self.test_roundtrip()
        self.path.write_bytes(b"changed")
        with self.assertRaises(ValueError):
            cache.inspect(self.exp,"trial","core","release")
        self.assertTrue(self.path.exists())

    def test_changed_copy_or_live_owner(self):
        self.path.write_bytes(b"modified")
        with self.assertRaises(ValueError):
            cache.inspect(self.exp,"trial","core","release")
        with patch.object(cache,"require_idle",side_effect=RuntimeError):
            with self.assertRaises(RuntimeError):
                cache.inspect(self.exp,"trial","core","release")
        self.assertEqual(self.path.read_bytes(),b"modified")

    def test_w3_needs_matching_probe_digest(self):
        (self.home/"result.json").write_text(json.dumps(dict(workload="W3-238106-s20261201-frozen-v1")))
        probe=self.home/"geography_serving_probe.json"
        data=json.loads(probe.read_bytes())
        for checksum in (None,"bad"):
            data["verified_files"]={"gold/streaming/provisional.duckdb":checksum}
            probe.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError,"inspection digest"):
                cache.inspect(self.exp,"trial","core","release")
            self.assertTrue(self.path.exists())
        data["verified_files"]["gold/streaming/provisional.duckdb"]=cache.digest(self.path)
        probe.write_text(json.dumps(data))
        cache.inspect(self.exp,"trial","core","release")
        cache.inspect(self.exp,"trial","core","restore")
        self.assertEqual(self.path.read_bytes(),b"original")
