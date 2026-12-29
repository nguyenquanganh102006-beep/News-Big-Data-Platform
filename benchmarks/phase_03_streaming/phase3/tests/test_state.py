"""Integration checks using the mounted locked dataset, outside timed runs."""
import json
import unittest
from pathlib import Path


@unittest.skipUnless(Path("/work/corpus.json").exists(), "needs Phase 3 Docker state")
class StateTest(unittest.TestCase):
    def test_causal_blocking(self):
        from phase3.pipeline import normalized, entry, tag, cd, pl
        rows = [normalized(i["article"]) for i in json.loads(
            Path("/work/corpus.json").read_text())["stream"][:12]]
        copy = dict(rows[0],article_key="zzzz",source="zzzz")
        for row in (copy, rows[-1]):
            earlier = [entry(v) for v in rows[:-1]]
            prior = [r[1] for r in earlier if r[0] <= cd._utc(row["pub_date"])]
            expected = cd.detect_duplicate_articles(pl.DataFrame(prior+[row]))
            tag(earlier,row)
            self.assertEqual({k:row[k] for k in cd.RESULT_COLUMNS},
                             expected.select(list(cd.RESULT_COLUMNS)).row(-1,named=True))
        self.assertTrue(copy["is_duplicate"])

    def test_initial_state(self):
        import duckdb
        for n in (0,50,400,800):
            with duckdb.connect(f"/work/history{n}.duckdb",read_only=True) as db:
                self.assertEqual(db.execute("select count(*) from context").fetchone()[0],n)
                self.assertEqual(db.execute("select count(*) from receipts").fetchone()[0],0)
