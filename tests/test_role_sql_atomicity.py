from copy import deepcopy
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from query_pack import DDL
from sql_atomicity import connect,exercise,setup,snapshot,apply
from sql_atomicity_lifecycle import validate


class AtomicityTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        with connect(self.root,"duckdb") as db:
            db.execute(DDL)
            db.execute("INSERT INTO articles VALUES ('a','source','test',NULL)")
            db.execute("INSERT INTO match_reviews VALUES ('a','pending')")

    def test_abrupt_writer_exit(self):
        r = exercise(self.root,"duckdb")
        self.assertEqual([v["observed"]["revision"] for v in r["phases"].values()],[0,0,0,1,2,3])
        self.assertEqual(r["baseline"]["content_sha256"],r["phases"]["retract"]["observed"]["content_sha256"])
        r.update(backend="duckdb",source_database_sha256="test",preparation={"rows":{"match_reviews":1}})
        proxy=deepcopy(r)
        proxy["backend"]="postgresql"
        for phase in proxy["phases"].values():
            if "marker" in phase:
                phase["marker"]["backend"]="postgresql"
        pair=dict(duckdb=r,postgresql=proxy)
        validate(pair)
        proxy["phases"]["correct"]["observed"]["content_sha256"]="different"
        with self.assertRaisesRegex(ValueError,"across SQL stores"):
            validate(pair)

    def test_out_of_order_and_corruption(self):
        with connect(self.root,"duckdb") as db:
            key = setup(db)
            with self.assertRaisesRegex(ValueError,"out of sequence"):
                apply(db,key,"correct")
            db.execute("UPDATE role_summary SET n_events=9")
            with self.assertRaisesRegex(ValueError,"totals"):
                snapshot(db,key)
