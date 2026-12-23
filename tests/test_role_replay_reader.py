from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from replay_reader import DashboardReader, verify_view


class ReaderTests(unittest.TestCase):
    def setUp(self):
        self.answer = dict(events=[["key", "area", None, 2, None, 1]],
                           articles=[["key", "title", 2, None]],
                           links=[["key", "key", "new_event"]], reviews=[["pending", "location"]])
        self.view = dict(
            events=pd.DataFrame([["e", "key", "area", None, 2, pd.NA, 1]],
                columns="event_id anchor_article_key province district total_fatalities total_injuries article_count".split()),
            articles=pd.DataFrame(self.answer["articles"], columns="article_key title fatalities injuries".split()),
            links=pd.DataFrame([["key", "e", "new_event"]], columns="article_key event_id decision".split()),
            reviews=pd.DataFrame(self.answer["reviews"], columns=["article_key","reasons"]))
        self.active = dict(id="first", parent=None, version="v1", end=1, answer=self.answer,
                           files={"gold.duckdb":"sealed"})
        self.source = SimpleNamespace(root=Path("private"), current=lambda:self.active)

    def test_same_offset_repair(self):
        with DashboardReader(self.source, 0.005, lambda path:self.view) as reader:
            self.assertEqual(reader.wait("first", 3)["version"], "v1")
            self.active = dict(self.active, parent="first", id="repaired", version="v2")
            self.assertEqual(reader.wait("repaired", 3)["version"], "v2")
        self.assertEqual(len(reader.receipts), 2)

    def test_reader_failure_propagates(self):
        self.view["events"].loc[0, "total_fatalities"] = 999
        with self.assertRaises(RuntimeError), DashboardReader(self.source, 0.005, lambda path:self.view) as reader:
            reader.wait("first", 3)

    def test_link_and_review(self):
        self.view["links"].loc[0,"event_id"] = "missing"
        with self.assertRaisesRegex(ValueError,"Dangling"):
            verify_view(self.view, self.answer)
        self.view["links"].loc[0,"event_id"] = "e"
        self.view["reviews"].loc[0,"reasons"] = "other"
        with self.assertRaisesRegex(ValueError,"reviews"):
            verify_view(self.view, self.answer)
