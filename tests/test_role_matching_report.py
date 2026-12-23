from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from matching_report import differences, summarize


class MatchingReportTests(unittest.TestCase):
    def test_reanchoring_and_reassignment(self):
        counts = dict(articles=5,events=2,linked=4,pending=1)
        mappings = dict(batch=dict(a="a",b="a",c="c",d="c",e=None),
                        stream=dict(a="b",b="b",c="c",d=None,e="c"))
        both = dict(batch=counts,stream=counts)
        stats = differences(mappings,both,set("abcde"))
        self.assertEqual(stats["same_event_pairs"],dict(both=1,batch_only=1,stream_only=1))
        self.assertEqual(stats["articles"],dict(same_members_other_anchor=2,different_members=1,
                                                 batch_only_linked=1,stream_only_linked=1))
        mappings["stream"]["a"]="x"
        with self.assertRaises(ValueError):
            differences(mappings,both,set("abcde"))

    def test_cold_and_warm_are_separate(self):
        rows = []
        for cache,warm in (("cold",0),("warm",1)):
            for rep in range(1,6):
                modes = {}
                for mode in ("batch","stream"):
                    elapsed = rep + int(mode=="stream") + 10*(1-warm)
                    modes[mode] = dict(mode=mode,cache_profile=cache,vectors_before=warm,vectors_after=45,
                                       duration_s=elapsed,throughput=3228/elapsed,encoder_warmup_s=warm,
                                       worker_wall_s=elapsed+warm+2,setup_and_exit_s=2,cpu_s=3,
                                       rss_peak_bytes=50,output_bytes=10)
                rows.append(dict(cache_profile=cache,repetition=rep,modes=modes))
        stats = summarize(rows)
        self.assertEqual(stats["cold"]["batch"]["duration_s"]["p50"],13)
        self.assertEqual(stats["warm"]["batch"]["duration_s"]["p50"],3)
        self.assertEqual(stats["warm"]["stream_minus_batch_s"]["bootstrap_95"],[1,1])
        with self.assertRaises(ValueError):
            summarize(rows[:-1])
        rows[0]["modes"]["batch"]["vectors_before"] = 1
        with self.assertRaises(ValueError):
            summarize(rows)
