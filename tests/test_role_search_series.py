from copy import deepcopy
from pathlib import Path
import sys
import unittest

import duckdb

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from search_series import jobs, exercise, order, validate, transaction
from search_report import summarize


class SearchSeries(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with duckdb.connect() as db:
            db.execute("CREATE TABLE articles(article_key VARCHAR,title VARCHAR,source VARCHAR,published_at TIMESTAMPTZ)")
            db.execute("INSERT INTO articles VALUES ('a','Crash','news',NULL),('b',NULL,'news',NULL)")
            cls.data=exercise(db,db,None,1)
            if db.execute("SELECT count(*) FROM articles").fetchone()!=(2,):
                raise ValueError("Leaked synthetic row")

    def test_retraction(self):
        self.assertEqual(self.data["answers"],self.data["changes"][-1]["fresh"])
        self.assertEqual(len(self.data["packs"]),21)

    def test_snapshot_utc(self):
        with duckdb.connect() as db:
            db.execute("SET TimeZone='Asia/Ho_Chi_Minh'")
            with transaction(db) as handle:
                self.assertEqual(handle.execute("SELECT current_setting('TimeZone')").fetchone(),("UTC",))

    def test_old_snapshot_changed(self):
        data=deepcopy(self.data)
        data["changes"][0]["old"]=data["changes"][0]["fresh"]
        with self.assertRaisesRegex(ValueError,"snapshot"):
            validate(data)

    def test_missing_query(self):
        data=deepcopy(self.data)
        data["packs"][3]["seconds"].pop()
        with self.assertRaisesRegex(ValueError,"pack"):
            validate(data)

    def test_paired_and_unpaired(self):
        rows=[]
        for job in jobs():
            data=deepcopy(self.data)
            data.update(job["output"]["expected"])
            for sample,indices in zip(data["packs"],order(data["repetition"])):
                sample["order"]=indices
            data.update(status="passed",trial_id=job["name"],database_sha256="db",articles_sha256="rows",
                        dataset_sha256="w3",core_sha256="core",setup={"rows":{"articles":2}},
                        index={"rows":2} if data["candidate"]=="elastic" else None,cleanup_exit_code=0,
                        baseline_image_unchanged=True,harness_sha256={k:"code" for k in
                        ("search_series.py","elastic_titles.py","elastic_probe.py","dashboard_queries.py","query_pack.py")})
            rows.append(data)
        self.assertEqual(summarize(rows)["measured_searches"],1470)
        rows[-1]["database_sha256"]="changed"
        with self.assertRaisesRegex(ValueError,"differ"):
            summarize(rows)
