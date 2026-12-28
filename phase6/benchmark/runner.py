"""One clean client process per cell repetition. Invoke via the guarded host launcher."""
import argparse
import json
import os
from time import perf_counter
from uuid import uuid4

from phase6 import datasets
from phase6.engines import create
from phase6.synchronization.source import Source,now
from .monitor import Monitor
from .execution import run_cell
from .resume import session,done,finish,require
from .workloads import cells,pilot_keys


def main():
    p=argparse.ArgumentParser()
    for key in ("session","stage","engine","cell","rep"):
        p.add_argument("--"+key,required=True)
    args=p.parse_args()
    if os.environ.get("PHASE6_BUDGET")!="1":
        raise SystemExit("Use the guarded launcher")
    folder=session(args.session)
    path=folder/"lock.json"
    if args.stage in ("official","stress"):
        from .resume import official_path
        path=official_path(folder)
    settings=json.loads(path.read_bytes())
    cell=next(c for c in cells(args.stage,args.engine) if c["cell"]==args.cell)
    if args.rep not in {str(i) for i in range(1,cell["repetitions"]+1)}:
        raise ValueError("Invalid repetition")
    key=cell["cell"]+"-"+args.rep
    if done(folder,key):
        return
    if args.stage!="correctness":
        require(folder,[f"correctness-{args.engine}-00-1"])
    if args.stage in ("official","stress"):
        require(folder,pilot_keys(args.engine))
        if json.loads((folder/"approved.json").read_bytes())["approval"]!=settings["approval"]:
            raise SystemExit("Review required")
    meta=datasets.manifest(cell["size"])
    current=json.loads((folder/"current.json").read_bytes())
    rec=dict(**cell,session=args.session,rep=int(args.rep),run_key=key,run_id=uuid4().hex,timestamp=now(),
        git=current["git"],observed_hardware=current.get("hardware"),engine_config_hash=settings["config"][args.engine],
        hardware=settings["hardware"],dataset_id=meta["id"],dataset_checksum=meta["checksum"],
        watermark=meta["watermark"],samples=[],updates=[],plans={},status="FAIL",error=None,
        correctness=False,version="unknown",metrics={},resources={})
    meter=Monitor()
    engine=create(args.engine)
    source=None
    try:
        t=perf_counter()
        frames=datasets.load(cell["size"])
        rec["prepare_ms"]=(perf_counter()-t)*1000
        with meter:
            t=perf_counter()
            engine.initialize()
            rec["version"]=engine.version
            if cell["scope"]=="e2e":
                source=Source(engine)
            rec["initialize_ms"]=(perf_counter()-t)*1000
            run_cell(engine,frames,rec,source)
            rec["dataset_version"]=meta["id"]
            rec["protocol_version"]=3
        rec.update(status="PASS",correctness=True)
    except Exception as exc:
        rec.update(error=type(exc).__name__,status="FAIL")
        raise
    finally:
        rec["resources"]=meter.result
        try:
            engine.cleanup()
            if source:
                source.close()
        except Exception:
            rec.update(status="FAIL",error="CleanupError")
            raise
        finally:
            finish(folder,key,rec)


if __name__=="__main__":
    main()
