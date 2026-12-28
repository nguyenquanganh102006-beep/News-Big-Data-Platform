"""One-CPU, no timing, no external servers. Only local correctness."""
from phase6.guard import protect,check


def small_trace(engine,frames):
    """A single real anchor plus the 12 scripted edits. No Mongo or full-size AQ8."""
    from phase6 import v2
    from phase6.v2.updates import target_event
    from phase6.validation import equivalent
    anchor=target_event(frames["events"])
    key=anchor["anchor_article_key"]
    reduced={k:(f.filter(event_id=anchor["event_id"]) if k=="events" else f.filter(article_key=key))
             for k,f in frames.items()}
    engine.refresh(reduced,"fixture")
    last=None
    for i,(action,new) in enumerate(v2.transitions(reduced),1):
        engine.apply_updates(new,str(i))
        with engine.pin():
            actual=v2.summarize({k:engine.read_table(k) for k in ("events","articles","links")})
        if not equivalent(actual,v2.summarize(new)) or (action=="replay" and not equivalent(last,actual)):
            raise ValueError("AQ8 "+action)
        last=actual
    print("AQ8 single-anchor trace verified",i)


def main():
    protect()
    from phase6.benchmark.launch import guard
    guard("local")
    from phase6 import datasets,v2,validation
    from phase6.benchmark.queries import read_back
    from . import create,NATIVE
    frames=datasets.load("S")
    watermark=datasets.manifest("S")["watermark"]
    for name in ("AN1","AN2"):
        check()
        engine=create(name)
        engine.initialize()
        try:
            engine.prepare_dataset(frames,watermark)
            if not validation.compare(v2.expected("AQ0"),read_back(engine,frames)):
                raise ValueError(name+" input mismatch")
            for qid in sorted(NATIVE):
                rows=engine.execute_query(qid,{})
                if not validation.compare(v2.expected(qid),rows):
                    print(qid,rows[:1],v2.expected(qid)[:1])
                    raise ValueError(name+" "+qid)
            print(name,len(NATIVE),"grouped queries + AQ0 passed")
            check()
            small_trace(engine,frames)
        finally:
            engine.cleanup()


if __name__=="__main__":
    main()
