from pathlib import Path
import json
from phase3.scenarios import scenarios

HERE = Path(__file__).resolve().parent
ENGINES = [f"S{i}" for i in range(5)]
GRIDS = {
    "S0":[(1,1,1),(1,1,16)],
    "S1":[(4,2,8),(8,4,16),(8,6,16),(8,8,16)],
    "S2":[(4,2,4),(8,2,8)],
    "S3":[(4,2,8),(8,3,16)],
    "S4":[(4,2,8),(8,3,16)]}


def config(engine,i):
    p,w,b = GRIDS[engine][i]
    i=min(i,1)
    return dict(engine=engine,partitions=p,workers=w,batch=b,writers=1 if engine=="S0" else 4,
                poll=(.05,.1)[i],trigger=((.5,1.) if engine=="S3" else (.025,.05))[i],
                checkpoint_ms=(1000,2000)[i])


def plan(family,label,source,count,n=5000,rate=None,duration=None,indices=None,fault="",delays=None):
    return dict(benchmark_id=family,scenario=label,source=source,count=count,history=n,rate=rate,
                duration=duration,indices=list(range(count)) if indices is None else indices,
                fault=fault,delays=delays)


def suite(mode,edge_count=None):
    if mode=="pilot":
        yield plan("P","paced","pilot",16,0,5,3.2,list(range(4,20)))
        return
    if mode=="bridge":
        yield plan("C","state5000","stream",20)
        return
    if mode in ("edges","official"):
        rows = range(edge_count) if edge_count is not None else json.loads(Path("/work/a2edges.json").read_bytes())
        yield plan("B0","cross","edges",len(rows),0)
        if mode=="edges":
            return
    if mode=="official":
        for item in scenarios("full",31):
            family,label,ids = item["benchmark_id"],item["scenario"],item["indices"]
            if family in ("B0","B6"):
                continue
            rate = item["rate"]
            yield plan(family,label,"stream",len(ids),item["history_n"],rate,
                       len(ids)/rate if family=="B3" else None,ids,label if family=="B5" else "",item["delays"])
            if label=="history-800":
                for n in (5000,20000):
                    yield plan("B4",f"history-{n}","stream",20,n)
        yield plan("B6","idle","stream",0,400,duration=30)
        for label,rate in zip(("Normal","High","Extreme"),(1,5,10)):
            yield plan("B7",label,"load",rate*120,5000,rate,120)
    if mode=="recovery":
        for label in ("before","after"):
            yield plan("B5",label,"edges",edge_count,0,5,fault=label)
