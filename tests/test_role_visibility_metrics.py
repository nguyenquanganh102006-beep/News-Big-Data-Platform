from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'benchmark/roles'))
from visibility_metrics import summarize


class VisibilityMetrics(unittest.TestCase):
    def test_waiting_population_drain_and_rates_use_actual_timestamps(self):
        rows=[{'article_key':'a','sent':0.,'ready':5.,'latency':5.},
              {'article_key':'b','sent':1.,'ready':3.,'latency':2.},
              {'article_key':'c','sent':2.,'ready':4.,'latency':2.}]
        result=summarize(rows,3)
        self.assertEqual(result['peak_sent_not_yet_visible'],3)
        self.assertEqual(result['drain_after_last_send_s'],3)
        self.assertEqual(result['observed_release_rate_per_s'],1)
        self.assertEqual(result['observed_visible_rate_per_s'],.6)

    def test_equal_time_events_do_not_invent_backlog(self):
        rows=[{'article_key':str(index),'sent':1.,'ready':1.,'latency':0.} for index in range(3)]
        self.assertEqual(summarize(rows)['peak_sent_not_yet_visible'],0)

    def test_corrupt_or_incomplete_observations_are_rejected(self):
        good={'article_key':'a','sent':1.,'ready':3.,'latency':2.}
        for rows,count in (([good],2),([good,good],None),([{**good,'ready':float('nan')}],None),([{**good,'latency':0.}],None)):
            with self.subTest(rows=rows),self.assertRaises(ValueError):summarize(rows,count)


if __name__=='__main__':unittest.main()
