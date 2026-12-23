import json
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import closing
from unittest.mock import patch

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmark/roles"))
from replay_inputs import partition, iter_input, digest, HISTORY, TRAFFIC
from replay_clock import summarize
from replay_traffic import Traffic, perf_counter
from replay_generations import Delivery
from replay_ledger import BulkState, run_profile


class ReplayInputTests(unittest.TestCase):
    def test_reopened_ledger_and_quarantine(self):
        def message(title, date="2026-11-17T08:00:00+07:00"):
            article = dict(source="tuoitre", link="https://tuoitre.vn/"+title+".htm",
                           title=title, content="", description="", pub_date=date)
            return json.dumps(dict(article=article, bronze_reference="synthetic")).encode()
        a, b, invalid = message("a"), message("b"), message("invalid", "")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with closing(BulkState(root/"control.duckdb")) as state:
                state.ingest([Delivery(i, row) for i, row in enumerate([a,b,invalid])])
                keys = [r[0] for r in state.db.execute("SELECT article_key FROM raw_articles").fetchall()]
                error = state.db.execute("SELECT error FROM kafka_messages WHERE offset_id=2").fetchone()[0]
                self.assertTrue(error)
            validation = dict(valid_keys=keys, invalid_records=[dict(row=2,error=error)])
            report = dict(profiles=dict(overlap=dict(messages=4,new_keys=0),holdout=dict(messages=3,new_keys=1)),
                          live_rows=1, valid_final_keys=2, invalid_after_holdout={1:error})
            signatures = []
            for profile, history in (("overlap",[a,b,invalid]), ("holdout",[a,invalid])):
                blocks = [(HISTORY,[Delivery(i, v) for i,v in enumerate(history)]),
                          (TRAFFIC,[Delivery(len(history),b)])]
                with patch("replay_ledger.iter_input", return_value=blocks):
                    result = run_profile(root, root/profile, profile, report, validation)
                signatures.append(result["facts_sha256"])
                def split(*args, only):
                    return [block for block in blocks if block[0] == only]
                with patch("replay_traffic.iter_input", side_effect=split):
                    with Traffic(root, report, profile).running() as traffic:
                        paced = run_profile(root, root/(profile+"-paced"), profile, report,
                                            validation, traffic=traffic)
                self.assertEqual(paced["traffic"]["sends_during_history"], 1)
                self.assertEqual(paced["traffic"]["send_to_journal_s"]["n"], 1)
                for key in ("wire_sha256", "facts_sha256", "counts"):
                    self.assertEqual(result[key], paced[key])
            self.assertEqual(signatures[0], signatures[1])

    def test_shift_quarantine_and_keep_live_order(self):
        keep, held, bad = partition(list("abcdef"), list("eb"), [
            dict(row=3, article_key="d", error="missing")])
        self.assertEqual((keep, held, bad), ([0,2,3,5], [4,1], {2:"missing"}))
        with self.assertRaises(ValueError):
            partition(list("abcdef"), ["d"], [dict(row=3, article_key="d", error="invalid")])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            report = dict(withheld_history_offsets_in_send_order=held, live_rows=2,
                          original_history_rows=6, profiles={"overlap":{"messages":8},"holdout":{"messages":6}})
            for name, key, values in ((HISTORY,"history_raw_sha256","abcdef"),(TRAFFIC,"traffic_raw_sha256","eb")):
                path = root/"datasets"/name/"raw.parquet"
                path.parent.mkdir(parents=True)
                pl.DataFrame({"title":list(values)}).write_parquet(path)
                report[key] = digest(path)
            for profile, expected in (("overlap","abcdefeb"), ("holdout","acdfeb")):
                items = [r for _, block in iter_input(root, report, profile, batch_size=2) for r in block]
                self.assertEqual([r.offset for r in items], list(range(len(expected))))
                self.assertEqual([json.loads(r.value)["article"]["title"] for r in items], list(expected))
                report["profiles"][profile]["new_keys"] = 2 if profile == "holdout" else 0
                with Traffic(root, report, profile, rate=50).running() as clock:
                    first = clock.read(clock.boundary, limit=1)
                    history = [r for block in clock.history() for r in block]
                    last = clock.read(clock.boundary+1)
                    self.assertEqual(history + list(first + last), items)
                    self.assertEqual(clock.read(clock.boundary), first + last)
                    self.assertEqual(clock.read(clock.end), ())
                    receipt = dict(end=clock.end, verified=True, read_s=perf_counter(),
                                   new_live_keys=clock.new)
                    stats = clock.metrics([receipt])
                    self.assertGreaterEqual(stats["sends_during_history_input"], 1)
                    self.assertEqual(stats["live_new_keys"], clock.new)
                    with self.assertRaises(ValueError):
                        clock.metrics([dict(receipt, read_s=clock.start)])
                with self.assertRaises(RuntimeError), clock.running():
                    pass

    def test_visibility_requires_receipts(self):
        for novel in (0, 3):
            reads = [dict(end=n, read_s=t, new_live_keys=min(novel,n-5), verified=True)
                     for n,t in ((5,11.2),(6,11.5),(8,15),(8,16))]
            args = (5, 3, 10, [10,11,12], reads, 1, novel)
            stats = summarize(*args)
            self.assertEqual(stats["peak_pending"], 2)
            self.assertEqual(stats["live_send_to_visible_s"]["p95"], 4)
            self.assertEqual(stats["drain_s"], 3)
            self.assertEqual(stats["sends_during_history"], 2)
            for change in (dict(verified=False), dict(end=9), dict(read_s=11.6), dict(new_live_keys=4)):
                original = reads[2]
                reads[2] = dict(original, **change)
                with self.assertRaises(ValueError):
                    summarize(*args)
                reads[2] = original
