import json
from datetime import datetime, timezone
from random import Random
import unittest

import polars as pl

from phase6.datasets.synthetic import balanced, generate
from phase6.datasets.validator import validate, fingerprint


def example():
    t = datetime(2026,3,1,12,tzinfo=timezone.utc)
    articles = pl.DataFrame(dict(article_key=["a","b","c"],source=["one","two","two"],
        language=["vi","en","en"],published_at=[t]*3,extraction_payload=["{}"]*3))
    event = pl.DataFrame(dict(event_id=["test"],anchor_article_key=["a"],article_count=[2],
        first_published_at=[t],last_published_at=[t],incident_date=["2026-03-01"],
        aggregation_evidence=['{"city":[{"article_key":"b"}]}']))
    x = articles.select("article_key","source","language").with_columns(
        pl.lit(None,dtype=pl.String).alias(k) for k in
        "country country_method province district ward road region city incident_date evidence_json".split())
    x = x.with_columns(pl.lit([],dtype=pl.List(pl.String)).alias("review_reasons"))
    catalog = articles.select("article_key","source","language").with_columns(
        is_duplicate=pl.lit(False),accident_label=pl.lit("accident"))
    return dict(events=event,articles=articles,
                links=pl.DataFrame(dict(article_key=["a","b"],event_id=["test","test"],
                                        decision=["new_event","matched"])),
                reviews=pl.DataFrame(dict(article_key=["c"],status=["pending"])),
                extracted=x,catalog=catalog)


class DatasetTest(unittest.TestCase):
    def test_balanced_random_permutation(self):
        counts = list(balanced(range(5),12,Random(7)))
        self.assertEqual(set(counts[:5]),set(range(5)))
        self.assertEqual(len(set(counts[10:])),2)

    def test_deterministic_correlated_clusters(self):
        original = example()
        a, b = (generate(original,6) for _ in range(2))
        self.assertEqual(validate(a),dict(events=6,articles=18,links=12,reviews=6,extracted=18,catalog=18))
        self.assertTrue(all(a[k].equals(b[k]) for k in a))
        self.assertEqual(original["events"]["event_id"][0],"test")
        self.assertGreater(a["events"]["incident_date"].n_unique(),1)
        keys = set(a["links"]["article_key"])
        self.assertFalse(set(original["articles"]["article_key"])&keys)
        for value in a["events"]["aggregation_evidence"]:
            self.assertIn(json.loads(value)["city"][0]["article_key"],keys)

    def test_payload_and_scale_axes(self):
        base=example()
        base["articles"]=base["articles"].with_columns(
            extraction_payload=pl.lit(json.dumps({"evidence":"x"*2000})))
        base["catalog"]=base["catalog"].vstack(base["catalog"].head(1).with_columns(
            article_key=pl.lit("outside"),accident_label=pl.lit("other")))
        for axis,background in (("gold",1),("e2e",6)):
            synthetic=generate(base,6,axis=axis)
            self.assertEqual(validate(synthetic)["catalog"],18+background)
            self.assertGreater(synthetic["articles"]["extraction_payload"].str.len_bytes().min(),2000)

    def test_integrity_and_identity(self):
        s = example()
        validate(s)
        s["reviews"] = s["reviews"].with_columns(article_key=pl.lit("a"))
        with self.assertRaises(ValueError):
            validate(s)
        self.assertNotEqual(fingerprint({"synthetic":True}),fingerprint({"synthetic":False}))
