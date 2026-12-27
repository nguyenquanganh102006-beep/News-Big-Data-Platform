from pathlib import Path
import json
from phase3.scenarios import scenarios

HERE = Path(__file__).resolve().parent
ENGINES = [f"S{i}" for i in range(5)]
GRIDS = {
    "S0":[(1,1,1),(1,1,16)],
    "S1":[(4,2,8),(8,4,16)],
    "S2":[(4,2,4),(8,2,8)],
    "S3":[(4,2,8),(8,3,16)],
    "S4":[(4,2,8),(8,3,16)]}


def config(engine,i):
    p,w,b = GRIDS[engine][i]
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
        rows = range(edge_count) if edge_count is not None else json.loads(Path("/work/v2edges.json").read_bytes())
        yield plan("B0","cross","edges",len(rows),0)
        if mode=="edges":
            return
    if mode=="official":
        trace = next(p for p in scenarios("full",31) if p["scenario"]=="trace")
        yield plan("B1","trace","stream",51,indices=trace["indices"],delays=trace["delays"])
        for size in (100,500):
            yield plan("B2",f"burst{size}","load",size)
        for size in (5000,20000):
            yield plan("B4",f"state{size}","stream",20,size)
    for label in (("before","after") if mode=="recovery" else ("before","after","duplicate","late","F5","F6")):
        ids = list(range(20))
        if label=="duplicate":
            ids += [1,0,3]
        if label=="late":
            ids = ids[1:]+[0]
        yield plan("B5",label,"stream",len(ids),5000,5,indices=ids,fault=label)
    if mode=="official":
        yield plan("B6","idle","stream",0,duration=60)
        for label,rate in zip(("Normal","High","Extreme"),(1,5,10)):
            yield plan("B7",label,"load",rate*120,5000,rate,120)
