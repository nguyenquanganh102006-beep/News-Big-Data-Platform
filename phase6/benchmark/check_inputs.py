"""Read-only validation of shared projections and independent scaling targets."""
from phase6.guard import protect, check


def main():
    protect()
    check()
    from phase6 import datasets, v2
    from phase6.engines import NATIVE
    from phase6.validation import compare
    from .queries import hybrid
    from .runner import targets
    from .workloads import CONFIG

    class Projection:
        def read_table(self,name):
            return frames[name]

    for size in ("S","M","L"):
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
            results=targets(size,frames,CONFIG["mixes"]["scaling"])
            n=len(frames["events"])
            if (set(results)!=set(CONFIG["mixes"]["scaling"]) or
                    results["AQ1.A1"]!=[dict(events=n)] or
                    sum(r["events"] for r in results["AQ4.cross"])!=n or
                    sum(r["events"] for r in results["AQ5.F3"])!=n):
                raise ValueError("Scaling invariant failed")
            print(size,n,"events, scaling targets verified",flush=True)
        del frames


if __name__=="__main__":
    main()
