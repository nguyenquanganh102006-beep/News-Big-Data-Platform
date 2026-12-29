"""Estimate official wall time only from this session's successful pilot evidence."""
import argparse
import json
from .resume import atomic, fingerprint, session
from .workloads import CONFIG, cells

# The only accepted change to a locked pilot is the removal of AN4 from
# the original v3 matrix. Both digests cover scoring, workloads and budgets.
BEFORE_TRINO_REMOVAL = "0a1bdea6b3974f1884d157a2903715f81999ac1eb5765ae673665c9f086cb249"
AFTER_TRINO_REMOVAL = "f1b2803a17e0acb26ab55f5c5af7bce1e330437bb11b8bd45210abd3548f02dd"


def reduced_scope(locks, current):
    if locks["approval"] == current:
        return False
    if ((locks["approval"],current) != (BEFORE_TRINO_REMOVAL, AFTER_TRINO_REMOVAL)
            or set(locks["config"]) != set(CONFIG["engines"]) | {"AN4"}):
        raise ValueError("Matrix or scoring changed")
    return True


def evidence(folder):
    locks = json.loads((folder/"lock.json").read_bytes())
    from .ranking import validate
    from .launch import approval
    from phase6.datasets import manifest
    current=approval()
    reduced=reduced_scope(locks,current)
    snap=manifest("S")
    rows, hashes, sequences = {}, {}, {}
    for eng in CONFIG["engines"]:
        for stage in ("correctness","pilot"):
            for cell in cells(stage,eng):
                key = cell["cell"]+"-1"
                path = folder/key
                run = json.loads((path/"passed.json").read_bytes())
                if (run["status"]!="PASS" or not run["correctness"] or run["run_key"]!=key or
                        run["engine_config_hash"]!=locks["config"][eng] or run["hardware"]!=locks["hardware"]
                        or any(run[k]!=v for k,v in cell.items())
                        or run!=json.loads((path/(run["run_id"]+".json")).read_bytes())):
                    raise ValueError("Inconsistent pilot or correctness checkpoint "+key)
                validate(run,cell,locks)
                sequence=run["sequence_sha256"]
                if (run["dataset_checksum"]!=snap["checksum"] or run["dataset_id"]!=snap["id"]
                        or sequences.setdefault(cell["scenario"],sequence)!=sequence):
                    raise ValueError("Pilot dataset or sequence mismatch")
                if cell["scenario"] in ("catalog","sync") and len(run["updates"])!=(12 if stage=="correctness" else 14):
                    raise ValueError("Incomplete write trace")
                hosts = [json.loads(p.read_bytes()) for p in path.glob("host-*.log")]
                host, = [h for h in hosts if h["run_id"]==run["run_id"] and h["done"] and h["exit_code"]==0]
                if host["measured"]!=run["stack"]:
                    raise ValueError("Meter disagreement "+key)
                hashes[key] = fingerprint([run,host])
                rows[eng,cell["scenario"]] = (run,host["wall_s"])
    return fingerprint([locks,hashes,current] if reduced else [locks,hashes]),rows


def forecast(folder):
    token,rows = evidence(folder)
    estimates = []
    for eng in CONFIG["engines"]:
        for cell in cells("official",eng):
            kind = cell["scenario"]
            base = {"cold":"warm","scale":"warm","read_write":"mixed","refresh":"sync"}.get(kind,kind)
            run,wall = rows[eng,base]
            elapsed = run["metrics"]["seconds"]
            cost = elapsed*cell["requests"]/run["requests"]
            if kind=="read_write":
                cost += rows[eng,"sync"][0]["metrics"]["seconds"]
            if kind=="refresh":
                cost = 0 if eng in ("AN0","AN4") else run["initial_load_ms"]/1000
            # Explicitly model linear growth for M/L. Never treat this as a measurement.
            ratio = {"S":1,"M":5000/1496,"L":15000/1496}[cell["size"]]
            load = run["initial_load_ms"]/1000
            seconds = max(0,wall-elapsed-load)+ratio*(load+cost)
            estimates.append(dict(cell=cell["cell"],proxy=base,seconds=seconds*cell["repetitions"]))
    return dict(approval=token,official_hours=sum(e["seconds"] for e in estimates)/3600,
                model="S pilot, linear scaling, 4-user proxy, no teardown or retry allowance",
                estimates=estimates)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--session",required=True)
    folder=session(parser.parse_args().session)
    result=forecast(folder)
    atomic(folder/"forecast-v3.json",result)
    print(result["official_hours"],"estimated hours. Review code:",result["approval"])
