"""Diagnostic only. No tuning or official counter increments."""
import json
from pathlib import Path
import sys
from .plans import suite,config
from .run import execute

if __name__=="__main__":
    data = json.loads(Path("/work/extended.json").read_bytes())
    data["edges"] = json.loads(Path("/work/a2edges.json").read_bytes())
    for name in sys.argv[1:]:
        for plan in suite("recovery",len(data["edges"])):
            if not execute("diagnostic",name,1,plan,config(name,0),data):
                raise RuntimeError("diagnostic failed")
