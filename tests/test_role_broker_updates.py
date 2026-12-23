import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from broker_updates import CASES, validate


class UpdateProof(unittest.TestCase):
    def setUp(self):
        self.cases = {}
        for name,keys,revision,offset in zip(CASES,["a","a","ab","b","b","b","b"],
                                             [1,2,3,4,4,4,4],[1,2,3,4,5,5,5]):
            self.cases[name] = dict(confirmed_keys=list(keys), revision=revision, committed=offset,
                                    events=dict(canonical=1,provisional=1),passed=True)
        self.proof = dict(cases=self.cases, source_sha256="core", processor="polars",
                          status="passed",production_pointer_unchanged=True,business_source_unchanged=True)

    def test_complete(self):
        self.assertEqual(len(validate(self.proof,"core")),7)

    def test_replay_revision_changed(self):
        self.cases["same_offsets_replayed"]["revision"] += 1
        with self.assertRaises(ValueError):
            validate(self.proof,"core")

    def test_old_article_survived_retraction(self):
        self.cases["retraction_removes_old_gold"]["confirmed_keys"].append("a")
        with self.assertRaises(ValueError):
            validate(self.proof,"core")

    def test_rebuild_has_extra_event(self):
        self.cases["obsolete_version_rebuild"]["events"]["provisional"] = 2
        with self.assertRaises(ValueError):
            validate(self.proof,"core")

    def test_stale_message_not_acked(self):
        self.cases["stale_capture_ignored"]["committed"] = 4
        with self.assertRaises(ValueError):
            validate(self.proof,"core")

    def test_missing_case(self):
        del self.cases["late_article"]
        with self.assertRaises(ValueError):
            validate(self.proof,"core")
