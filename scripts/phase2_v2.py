"""Run complete v2 pairs in separate containers, retaining even cgroup OOM evidence."""
import json
import subprocess
import sys
import time
from uuid import uuid4

from scripts.phase2_suite import CMD, ORDER, OUT, get

V2 = OUT/"v2"
LOADS = ("normal", "stress", "high", "extreme")


def run(names, retry=False, six=False, unlimited=False):
    dest = V2/"retry" if retry else V2
    if six:
        dest = V2/"retry6"
    if unlimited:
        dest = V2/"unlimited"
    (dest/"raw").mkdir(exist_ok=True, parents=True)
    env = json.loads((OUT/"environment.json").read_text())
    assert get(["docker", "image", "inspect", "a2p2full", "--format", "{{.Id}}"]) == env["image"]
    version = dict(env, version=2, workers=4, worker_polars=1, spark="local[4]",
                   hadoop_maps=4, reducers=1, partitions=4, loads=LOADS)
    if six:
        version["memory_GiB"] = 6
    if unlimited:
        version.update(memory_GiB=None, docker_memory_bytes=int(get(["docker","info","--format","{{.MemTotal}}"])))
    (dest/"environment.json").write_text(json.dumps(version, indent=2)+"\n")
    for run_id, order in enumerate((ORDER, ORDER[::-1]), 1):
        for name in names:
            if name not in LOADS or not (OUT/(name+".json")).is_file():
                raise ValueError("Missing snapshot "+name)
            for engine in order:
                filename = f"{engine}-{name}-{run_id}.json"
                if retry and not json.loads((V2/"raw"/filename).read_text()).get("oom"):
                    continue
                path = dest/"raw"/filename
                if path.exists():
                    continue
                progress = dest/"progress.json"
                progress.unlink(missing_ok=True)
                tag = "p2-"+uuid4().hex[:12]
                print("START", time.ctime(), path, tag, flush=True)
                cmd = [x for x in CMD[:-1] if x != "--rm"]
                if six:
                    cmd[4:4] = ["-f", "scripts/phase2_6g.yaml"]
                if unlimited:
                    cmd[4:4] = ["-f", "scripts/phase2_unlimited.yaml"]
                if retry:
                    cmd += ["-e", "PHASE2_RETRY=1"]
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
    if sys.argv[1:] == ["--retry-unlimited"]:
        run(LOADS, retry=True, unlimited=True)
    elif sys.argv[1:] == ["--retry-6g"]:
        run(LOADS, retry=True, six=True)
    elif sys.argv[1:] == ["--retry-oom"]:
        run(LOADS, retry=True)
    else:
        run(sys.argv[1:] or LOADS)
