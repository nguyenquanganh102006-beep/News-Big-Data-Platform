"""Run disjoint tuning trace serially, then select minimum valid end-to-end P95."""
import json
from pathlib import Path
import subprocess
import sys

GRID = {"S0":[1],"S1":[2,4],"S2":[.05,.2],"S3":[.5,1,2,5],"S4":[1,2]}
ROOT = Path(__file__).parent


def main():
    lock = {}
    for engine,values in GRID.items():
        for value in values:
            subprocess.run([sys.executable,"-u","-m","phase3.runner","--mode","pilot",
                            "--session","pilots","--engine",engine,"--resume","--tuning",str(value)],check=True)
        rows = [json.loads(p.read_text()) for p in (ROOT/"results/pilots").glob(engine+"-*.json")]
        valid = [r for r in rows if r["status"]=="completed"]
        if {r["tuning"] for r in valid}!=set(values):
            raise ValueError(engine)
        lock[engine] = min(valid,key=lambda r:r["latency_p95"])["tuning"]
    print(lock)
    (ROOT/"locked.json").write_text(json.dumps(lock,indent=2)+"\n")


if __name__=="__main__":
    main()
