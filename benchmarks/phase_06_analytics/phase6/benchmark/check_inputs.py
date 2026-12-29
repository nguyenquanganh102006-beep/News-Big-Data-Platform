"""Read-only validation of shared projections and independent scaling targets."""
from phase6.guard import protect, check


def main():
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument("--size",choices=("S","M","L"))
    size_arg=parser.parse_args().size
    protect()
    from .launch import guard
    guard("inputs")
    from phase6 import datasets, v2
    from phase6.engines import NATIVE
    from phase6.validation import compare
    from .queries import hybrid
    from phase6.engines.performance import requests,reference_query
    from .workloads import CONFIG

    class Projection:
        def read_table(self,name):
            return frames[name]

    for size in ([size_arg] if size_arg else ("S","M","L")):
        check()
        frames=datasets.load(size)
        if size=="S":
            for qid,spec in v2.catalog().items():
                if qid not in NATIVE and qid!="AQ8":
                    actual=hybrid(Projection(),qid,spec["params"],frames)
                    if not compare(v2.expected(qid),actual):
                        raise ValueError(qid)
            print("S shared projections verified",flush=True)
        else:
            n=len(frames["events"])
            variants=requests(frames,CONFIG["seed"])
            if set(q for q,_ in variants)!=set(CONFIG["mixes"]["scaling"]):
                raise ValueError("Incomplete scaling workload")
            for q,params in variants:
                if not isinstance(reference_query(frames,q,params),list):
                    raise ValueError(q)
            print(size,n,"events, scaling targets verified",flush=True)
        del frames


if __name__=="__main__":
    main()
