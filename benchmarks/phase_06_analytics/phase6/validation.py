"""Compare normalized JSON output, retaining duplicate rows and order of nested pages."""
from math import isclose
import json
from .inventory import ROOT, digest, encode
from .report import schema


def equivalent(a,b):
    if type(a) is not type(b):
        return False
    if isinstance(a,dict):
        return a.keys()==b.keys() and all(equivalent(v,b[k]) for k,v in a.items())
    if isinstance(a,list):
        return len(a)==len(b) and all(equivalent(x,y) for x,y in zip(a,b))
    if isinstance(a,float):
        return isclose(a,b,abs_tol=1e-9,rel_tol=1e-9)
    return a==b


def compare(expected,actual,ordered=False):
    if len(expected)!=len(actual) or schema(expected)!=schema(actual):
        return False
    if ordered:
        return equivalent(expected,actual)
    def key(row):
        return encode({k:v for k,v in row.items() if not isinstance(v,float)}),encode(row)
    return equivalent(sorted(expected,key=key),sorted(actual,key=key))


def verify():
    folder=ROOT/"results/expected_queries"
    catalog=json.loads((ROOT/"config/queries.json").read_text(encoding="utf8"))
    index=json.loads((folder/"checksums.json").read_text(encoding="utf8"))
    if set(catalog)!=set(index):
        raise ValueError("Index mismatch")
    for key,q in catalog.items():
        rows=json.loads((folder/q["result"]).read_text(encoding="utf8"))
        if (q["output"]!=schema(rows) or q["expected"]!=index[key]
                or index[key]!=dict(rows=len(rows),sha256=digest(rows))):
            raise ValueError(key)
    print(len(index),"reference files verified")


if __name__=="__main__":
    verify()
