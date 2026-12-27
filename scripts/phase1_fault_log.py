"""Capture only matching block and death records from the isolated Phase 1 NameNode."""
import argparse
from datetime import datetime
import json
from pathlib import Path
import re
import subprocess


def timestamp(s):
    return datetime.fromisoformat(s[:26]+"+00:00")


def collect(folder):
    lines = subprocess.check_output(
        ["docker","logs","--timestamps","a2phase1-nn-1"],stderr=subprocess.STDOUT
    ).decode(errors="replace").splitlines()
    records = []
    for path in sorted((folder/"raw").glob("rf*.json")):
        trial = json.loads(path.read_bytes())
        death = trial["dead_event"]
        if death not in lines:
            raise ValueError(f"No death log for {path}")
        before = trial["placements"][0]["blocks"]
        by_id = {b["block_id"]: set(b["locations"]) for b in before.values()}
        added = set()
        end = datetime.fromisoformat(trial["start_request"])
        events = []
        for line in lines:
            match = re.search(r"addStoredBlock: (\S+) is added to blk_(\d+)_", line)
            if not match or not timestamp(death) <= timestamp(line) < end:
                continue
            dest, block = match[1], int(match[2])
            if block in by_id and dest not in by_id[block]:
                added.add((block,dest))
                events.append(line)
        records.append(dict(trial=path.stem,death=death,added=events,
                            new_copies=len(added),last_add_after_detection_s=(
                                (timestamp(events[-1])-timestamp(death)).total_seconds() if events else None)))
    (folder/"namenode.json").write_text(json.dumps(records,indent=2)+"\n",encoding="utf8")
    print([(r["trial"],r["new_copies"],r["last_add_after_detection_s"]) for r in records])


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--folder",type=Path,default=Path("docs/benchmark/phase_1_fault"))
    collect(parser.parse_args().folder)
