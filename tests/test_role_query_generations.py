import tempfile
from pathlib import Path
import sys
import unittest
import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from cache_latency import next_generation
from query_pack import DDL
from query_generations import reference, duck_reader, measure, summary
from w6_sql import plan, order, validate
from w6_report import paired_stats


class GenerationQueries(unittest.TestCase):
    def test_engine_comparison_pairs_by_repetition(self):
        values = {k:{i:i+offset for i in range(5,0,-1)}
                  for offset,k in enumerate(("duckdb","spark","presto"))}
        self.assertEqual(paired_stats(values)["spark"]["minus_duckdb"]["median"],1)
        del values["presto"][3]
        with self.assertRaises(ValueError):
            paired_stats(values)

    def test_balanced_trials(self):
        jobs = plan("earlier")["jobs"]
        self.assertEqual(len(jobs), 15)
        self.assertEqual({job["output"]["expected"]["candidate"] for job in jobs[::3]},
                         {"duckdb","spark","presto"})
        self.assertEqual({order(i)[0] for i in range(1,6)}, {1,5,10})
        self.assertEqual(len({job["name"] for job in jobs}), 15)

    def test_concurrent_publication_and_rollback(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp)/f"{i}.duckdb" for i in range(2)]
            with duckdb.connect(str(paths[0])) as db:
                db.execute(DDL)
                db.execute("""INSERT INTO events VALUES ('e',NULL,1,NULL,'VN',NULL,NULL,NULL,NULL,NULL,NULL);
                    INSERT INTO articles VALUES ('a','s','Tai nạn',NULL);
                    INSERT INTO event_articles VALUES ('a','e')""")
            next_generation(*paths)
            queries, expected = reference(paths)
            groups = []
            for clients in order(1):
                result = measure(Path(tmp)/str(clients), clients, queries, expected,
                                 lambda stack: duck_reader(stack, paths))
                self.assertEqual(len(result["samples"]), 5*clients)
                groups.append(result)
                self.assertEqual(result["phases"]["overlap"]["pack_s"]["n"], clients)
                self.assertEqual(len(result["phases"]["after"]["query_s"]),14)
                with self.assertRaises(ValueError):
                    summary(result["samples"][:-1], clients, queries)
            validate(dict(repetition=1, packs=80, groups=groups))
            groups[-1]["samples"][0]["sha256"] = "wrong"
            with self.assertRaises(AssertionError):
                validate(dict(repetition=1, packs=80, groups=groups))

    def test_fail_on_stale_and_release_peers(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(ValueError, "Inconsistent dashboard"):
                measure(Path(tmp)/"pointer", 5, {"q": ("sql", [])}, [{"q":0},{"q":1}],
                        lambda stack: lambda generation,sql,args: 0)
