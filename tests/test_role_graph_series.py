import sys
from pathlib import Path
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from graph_series import measure,signature,ORIGIN
from graph_series_lifecycle import schedule,summarize


class GraphComparison(unittest.TestCase):
    def trials(self):
        return [dict(rep=i,backend=b,origin=ORIGIN,source_sha256="s",core_sha256="c",dataset_sha256="d",
                     rows={"events":2},validation={"status":"passed"},
                     **measure(lambda name:[[name,1,None]],i)) for i,b in schedule()]

    def test_twenty_warm_packs(self):
        result=summarize(self.trials())
        self.assertEqual(result["source_places"]["duckdb"][0]["warm_s"]["n"],20)
        self.assertEqual(len(result["pack"]["neo4j_minus_duckdb_p95_s"]["pairs"]),5)

    def test_multiplicity(self):
        self.assertNotEqual(signature([[1],[1]]),signature([[1]]))
        self.assertEqual(signature([[1],[None]]),signature([[None],[1]]))

    def test_mismatched_graph(self):
        trials=self.trials()
        trials[5]["answers"]["source_places"]["rows"]=7
        with self.assertRaisesRegex(ValueError,"differ"):
            summarize(trials)

    def test_incomplete(self):
        trials=self.trials()
        trials[-1]["warm"].pop()
        with self.assertRaisesRegex(ValueError,"Missing"):
            summarize(trials)

    def test_unstable_fetch(self):
        iterator=iter(range(84))
        with self.assertRaisesRegex(ValueError,"Unstable"):
            measure(lambda name:[[next(iterator)]],1)

    def test_out_of_order(self):
        trials=self.trials()
        trials[0]["first"]["order"].reverse()
        with self.assertRaisesRegex(ValueError,"sequence"):
            summarize(trials)
