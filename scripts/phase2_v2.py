"""Run complete v2 pairs in separate containers, retaining even cgroup OOM evidence."""
import json
import subprocess
import sys
import time
from uuid import uuid4

from scripts.phase2_suite import CMD, ORDER, OUT, get

V2 = OUT/"v2"
LOADS = ("normal", "stress", "high", "extreme")


def run(names):
    (V2/"raw").mkdir(exist_ok=True, parents=True)
    env = json.loads((OUT/"environment.json").read_text())
    assert get(["docker", "image", "inspect", "a2p2full", "--format", "{{.Id}}"]) == env["image"]
    version = dict(env, version=2, workers=4, worker_polars=1, spark="local[4]",
                   hadoop_maps=4, reducers=1, partitions=4, loads=LOADS)
    (V2/"environment.json").write_text(json.dumps(version, indent=2)+"\n")
    for run_id, order in enumerate((ORDER, ORDER[::-1]), 1):
        for name in names:
            if name not in LOADS or not (OUT/(name+".json")).is_file():
                raise ValueError("Missing snapshot "+name)
            for engine in order:
                path = V2/"raw"/f"{engine}-{name}-{run_id}.json"
                if path.exists():
                    continue
                progress = V2/"progress.json"
                progress.unlink(missing_ok=True)
                tag = "p2-"+uuid4().hex[:12]
                print("START", time.ctime(), path, tag, flush=True)
                cmd = [x for x in CMD[:-1] if x != "--rm"]
                start = time.monotonic()
                p = subprocess.run(cmd+["--name",tag,"-e","PHASE2_WORKERS=4","batch",
                                       "python","-m","scripts.phase2_run",name,engine,str(run_id)])
                state = json.loads(get(["docker","inspect","--format","{{json .State}}",tag]))
                if not path.exists():
                    evidence = json.loads(progress.read_text()) if progress.exists() else {}
                    evidence.update(engine=engine, workload=name, run=run_id, ok=False,
                                    oom=state["OOMKilled"], exit_code=state["ExitCode"],
                                    wall_s=time.monotonic()-start,
                                    error="cgroup OOM" if state["OOMKilled"] else f"exit {p.returncode}")
                    path.write_text(json.dumps(evidence, indent=2)+"\n")
                print("END", path, p.returncode, flush=True)
                subprocess.run(["docker","rm",tag],check=True)
                progress.unlink(missing_ok=True)


if __name__ == "__main__":
    run(sys.argv[1:] or LOADS)
