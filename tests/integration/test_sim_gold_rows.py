import unittest
from datetime import datetime

from scripts.simulation.sim_gold_rows import gold_rows
from scripts.simulation.sim_variants import variants


class SimGoldTests(unittest.TestCase):
    def test_independent_events(self):
        ids = set()
        for source in ("vnexpress", "pressenterprise.com"):
            original = dict(source=source, article_key="parent")
            with self.assertRaises(ValueError):
                gold_rows(original)
            for row in variants(original):
                result = gold_rows(row)
                self.assertEqual(result, gold_rows(row))
                event, link, article = (result[k] for k in ("events", "links", "articles"))
                self.assertEqual(link["event_id"], event["_id"])
                self.assertEqual(article["_id"], link["_id"])
                self.assertEqual(article["fatalities"], event["total_fatalities"])
                self.assertEqual(article["injuries"], event["total_injuries"])
                self.assertLess(
                    datetime.fromisoformat(event["time_occurred"]),
                    datetime.fromisoformat(article["published_at"]),
                )
                self.assertTrue(all(v["simulation_id"] == "sim124" for v in result.values()))
                ids.add(event["_id"])
                with self.assertRaises(ValueError):
                    gold_rows(dict(row, link="https://example.org"))
        self.assertEqual(len(ids), 18)
