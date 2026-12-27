"""Extract the NameNode timeline before tearing down the isolated cluster."""
import argparse
import csv
import json
from pathlib import Path
import re
import subprocess


def extract(folder, container):
    logs = subprocess.check_output(["docker", "logs", container], stderr=subprocess.STDOUT).decode(
        "utf8", errors="replace").splitlines()
    cases = sorted((json.loads(f.read_bytes()) for f in (folder/"raw").glob("hdfs-*-?.json")),
                   key=lambda r:r["utc"])
    lines = [line for line in logs if "removeDeadDatanode: lost heartbeat" in line]
    if len(lines) != len(cases):
        raise ValueError("need a fresh cluster log with one loss per run")
    with (folder/"failure_timeline.csv").open("w", newline="", encoding="utf8") as stream:
        w = csv.writer(stream, lineterminator="\n")
        w.writerow(["case", "run", "event", "utc_second", "file", "nn_http_status"])
        for r, lost in zip(cases, lines):
            start = r["utc"][:19].replace("T"," ")
            # Identify this run by the CREATE of its unique base file.
            group = next(re.search("/phase1/([0-9a-f]+)/base/", line)[1] for line in logs
                         if line[:19] >= start and "/base/part-00000.parquet?op=CREATE" in line)
            calls = [line for line in logs if f"/phase1/{group}/" in line and "?op=OPEN&" in line]
            n = r["files"]
            # full, 4h, 72h, open one byte, choose victim, degraded, restored.
            if len(calls) != n*6+1:
                raise ValueError(f"unexpected OPEN count: {len(calls)}")
            w.writerow([r["case"],r["run"],"removeDeadDatanode",lost[:19],"",""])
            for line in calls[4*n+1:5*n+1]:
                w.writerow([r["case"],r["run"],"OPEN",line[:19],line.split(group+"/")[1].split("/")[0],
                            line.split('HTTP/1.1" ')[1].split()[0]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--folder", type=Path, default=Path("docs/benchmark/phase_1"))
    parser.add_argument("--nn", default="a2phase1-nn-1")
    args = parser.parse_args()
    extract(args.folder, args.nn)
