import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import duckdb

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"benchmark/roles"))
from replay_generations import Delivery
from replay_inputs import HISTORY
from replay_mixed import changes, execute
from replay_reader import DashboardReader
from replay_serving import serve, signature
from replay_traffic import Traffic


def delivery(i, title, hour, key="a"):
    row = dict(source="tuoitre",link="https://tuoitre.vn/"+key+".htm", title=title,
               content="", description="", pub_date="2026-11-17T08:00:00+07:00",
               crawled_at=f"2026-12-01T{hour:02d}:00:00+00:00")
    return Delivery(i,json.dumps(dict(article=row, bronze_reference="sample")).encode())


class MixedTests(unittest.TestCase):
    def test_unchanged_gold_receives_fresh_dashboard_watermark(self):
        import pandas as pd
        record = delivery(0,"old",8)
        report = dict(profiles={"overlap":dict(messages=2,new_keys=0)},live_rows=1)
        keys = []
        answer = {k:[] for k in ("articles","events","links","reviews")}
        columns = dict(events="event_id anchor_article_key province district total_fatalities total_injuries article_count",
                       articles="article_key title fatalities injuries", links="article_key event_id decision",
                       reviews="article_key reasons")
        view = {k:pd.DataFrame(columns=v.split()) for k,v in columns.items()}
        def split(*args, only):
            return [(only,[record if only==HISTORY else Delivery(1,record.value)])]
        def projection(command, check):
            path, folder = map(Path,command[-2:])
            with duckdb.connect(str(path),read_only=True) as db:
                keys.extend(r[0] for r in db.execute("SELECT article_key FROM raw_articles").fetchall())
            (folder/"answer.json").write_text(json.dumps(dict(answer=answer,keys_sha256=signature(keys))))
            (folder/"gold.duckdb").write_bytes(b"synthetic sealed bytes")
        def reader(source, interval):
            return DashboardReader(source,0.01,lambda path:view)
        with (TemporaryDirectory() as tmp, patch("replay_traffic.iter_input",side_effect=split),
              patch("replay_serving.DashboardReader",reader),
              patch("replay_serving.subprocess.run",side_effect=projection) as project):
            # The serving contract checks the expected raw key count before the first projection.
            from replay_mixed import journal
            with journal(Path(tmp)/"reference.duckdb") as state:
                state.ingest([record])
                expected = [r[0] for r in state.db.execute("SELECT article_key FROM raw_articles").fetchall()]
            result = serve(None,Path(tmp),Traffic(None,report,"overlap",rate=10),"kappa",{},expected)
            self.assertEqual(project.call_count,1)
            self.assertEqual([r["end"] for r in result["publications"]],[1,2])
            self.assertEqual([r["reused"] for r in result["publications"]],[False,True])
            self.assertEqual(result["timing"]["live_new_keys"],0)

    def test_stale_change_and_new_key(self):
        history = [delivery(0,"old",8)]
        live = [delivery(1,"corrected",10),delivery(2,"obsolete",9),delivery(3,"new",11,"b")]
        report = dict(profiles={"holdout":dict(messages=4,new_keys=1)},live_rows=3)
        def split(*args, only):
            return [(only, history if only == HISTORY else live)]
        with TemporaryDirectory() as tmp, patch("replay_traffic.iter_input",side_effect=split):
            for strategy in ("batch","lambda","kappa"):
                folder = Path(tmp)/strategy
                seen = {}
                def publish(path,end):
                    with duckdb.connect(str(path),read_only=True) as db:
                        self.assertEqual(db.execute("SELECT count(*) FROM kafka_messages").fetchone()[0],end)
                        seen[end] = sorted(json.loads(row[0])["title"] for row in
                                           db.execute("SELECT payload FROM raw_articles").fetchall())
                with Traffic(None,report,"holdout",rate=50).running() as traffic:
                    _, result = execute(folder,traffic,strategy,publish,size=2)
                self.assertEqual(result["cuts"], [4] if strategy=="batch" else [1,3,4])
                self.assertEqual(seen[4],["corrected","new"])
                if strategy != "batch":
                    self.assertEqual(seen[3],["corrected"])
            speed = Path(tmp)/"lambda"/"speed.duckdb"
            with duckdb.connect(str(speed)) as db:
                db.execute("UPDATE changes SET envelope='corrupt' WHERE pos=2")
                with self.assertRaises(ValueError):
                    changes(db,1,3)
