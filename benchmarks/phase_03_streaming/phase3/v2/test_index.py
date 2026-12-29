"""Run unit cases with unittest or --real for the pinned 5k differential test."""
import argparse
from collections import Counter
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from time import perf_counter
import unittest

import duckdb
from phase3 import pipeline as v1
from phase3.v2.index import Index, precompute


def sample(key, hours=0, **kwargs):
    raw = dict(source="a", title="Road collision at Highway 15",
               description="A truck crashed into another car early this morning",
               content="Police report that the collision happened early this morning on Highway 15",
               link="https://example.org/"+key, normalized_url="https://example.org/"+key,
               article_key=key, language="en", input_fingerprint=key,
               pub_date=(datetime(2026,1,2,tzinfo=timezone.utc)+timedelta(hours=hours)).isoformat())
    return dict(raw,**kwargs)


def compare(history, index, row, use_cache=True):
    actual,expected = row.copy(),row.copy()
    if use_cache:
        actual["_v2_features"] = json.loads(json.dumps(precompute(actual)))
    current,metrics = index.tag(actual)
    baseline = v1.tag(history, expected)
    if expected!=actual or current!=baseline:
        diff = {k:(expected[k],actual.get(k)) for k in expected if expected[k]!=actual.get(k)}
        raise AssertionError((row["article_key"],diff))
    history.append(baseline)
    index.append(current)
    return actual,metrics


class TestIndex(unittest.TestCase):
    def test_inclusive_and_late(self):
        history, index = [], Index()
        for k,h,expected in (("first",0,False),("expired",25,False),("edge",24,True),
                              ("back",1,True),("before",-1,False)):
            out,m = compare(history,index,sample(k,h))
            self.assertEqual(out["is_duplicate"],expected)
            self.assertEqual(m["active_l1"],sum(h-24<=int((r[0]-history[0][0]).total_seconds()/3600)<=h
                                                for r in history[:-1]))
        restart = Index(history)
        restart.append(history[-1])
        self.assertEqual(len(restart),len(history))
        compare(history,restart,sample("after_restart",4),False)

    def test_guards_and_ties(self):
        h,index = [],Index()
        for row in [sample("z"), sample("a"), sample("b",language=None),
                    sample("c",language="vi"), sample("d",description="short",content=""),
                    sample("e",content="2 killed in this collision on Highway 15"),
                    sample("f",description="A truck crashed into another car early this morning today"),
                    sample("g",source="z")]:
            compare(h,index,row)
        self.assertIn(0,index.exact(h[0]))
        self.assertEqual(index.by_id["a"],1)

    def test_corpus_and_scores(self):
        h,index = [],Index()
        for i in range(10):
            compare(h,index,sample(str(i), i-24, title=f"Highway {i}", content=f"Route {i}"))
        compare(h,index,sample("base"))
        out,_ = compare(h,index,sample("near",title="Road collision at Highway 15 today"))
        self.assertTrue(out["is_duplicate"])
        self.assertNotEqual(out["duplicate_similarity"],1)
        out,_ = compare(h,index,sample("candidate",content=sample("base")["content"]+" today"))
        self.assertEqual(out["duplicate_status"],"candidate")


def real(count):
    src = Path("/work/extended.json").read_bytes()
    corpus = json.loads(src)
    with duckdb.connect("/work/history5000.duckdb", read_only=True) as db:
        history = [v1.entry(json.loads(x)) for x, in db.execute("SELECT payload FROM context").fetchall()]
    assert len(history)==5000
    started = perf_counter()
    index = Index(history)
    build = perf_counter()-started
    report = dict(data_sha256=sha256(src).hexdigest(),history=len(history),build_seconds=build,
                  cpu_max=Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
                  ram_max=int(Path("/sys/fs/cgroup/memory.max").read_text()),records=[])
    print(json.dumps(report),flush=True)
    for i,item in enumerate(corpus["stream"][:count]):
        actual = v1.normalized(item["article"])
        expected = actual.copy()
        current,m = index.tag(actual)
        before = perf_counter()
        base = v1.tag(history,expected)
        v1_ms = (perf_counter()-before)*1000
        if expected!=actual or base!=current:
            raise AssertionError((i, {k:(expected[k],actual[k]) for k in v1.cd.RESULT_COLUMNS}))
        history.append(base)
        index.append(current)
        result = dict(seq=i,v1_ms=v1_ms,v2_ms=m["l1_lookup"]+m["l1_decision"],
                      label=actual["duplicate_status"],**m)
        report["records"].append(result)
        print(json.dumps(result),flush=True)
    report.update(equal=True,labels=Counter(r["label"] for r in report["records"]))
    print(json.dumps(report),flush=True)


if __name__=="__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--real",type=int)
    args = parser.parse_args()
    if args.real:
        real(args.real)
    else:
        unittest.main()
