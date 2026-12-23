from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from matching_windows import contrast, plan


class WindowControls(unittest.TestCase):
    def setUp(self):
        self.maps = dict(batch24={"a":"a","b":"a"}, batch48={"a":"a","b":None},
                         stream24={"a":"a","b":"a"}, stream48={"a":"a","b":"b"})
        self.counts = {k:dict(articles=2, events=len(set(v.values())-{None}),
                              linked=sum(x is not None for x in v.values()),
                              pending=sum(x is None for x in v.values())) for k,v in self.maps.items()}

    def test_distinguish_window_and_mode(self):
        rows = contrast(self.maps,self.counts,{"a","b"})
        self.assertEqual(len(rows),4)
        self.assertEqual(rows["batch_radius"]["articles"]["left_only_linked"],1)
        self.assertEqual(rows["mode_at_24h"]["changed_assignment_or_anchor"],0)
        self.assertEqual(rows["mode_at_48h"]["articles"]["right_only_linked"],1)
        self.assertEqual(rows["stream_radius"]["same_event_pairs"]["left_only"],1)

    def test_no_unmatched_controls(self):
        self.maps["stream48"].pop("b")
        with self.assertRaisesRegex(ValueError,"article set"):
            contrast(self.maps,self.counts,{"a","b"})

    def test_plan_requires_frozen_reference(self):
        config = plan("windows","prior","reference")
        self.assertEqual(config["requires_queue"],"prior.json")
        expected = config["jobs"][0]["output"]["expected"]
        self.assertEqual(expected["reference_sha256"],"reference")
        self.assertFalse(expected["ranking_eligible"])
