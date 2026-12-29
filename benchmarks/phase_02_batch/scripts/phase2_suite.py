"""Host launcher. Only run from repository root with the isolated HDFS stack ready."""
import json
import hashlib
from pathlib import Path
import platform
import subprocess
import sys
import time

OUT = Path("docs/benchmark/phase_2")
CMD = ["docker", "compose", "-f", "scripts/phase2.yaml", "run", "--rm", "-T", "batch"]
ORDER = ("B0", "B1", "B2", "B3")


def get(args):
    return subprocess.check_output(args, text=True).strip()


def run():
    (OUT/"raw").mkdir(parents=True, exist_ok=True)
    env = OUT/"environment.json"
    weights = next(Path("data/models/fastembed").rglob("model_optimized.onnx"))
    info = dict(model_sha256=hashlib.sha256(weights.read_bytes()).hexdigest(),
                model=weights.parent.name, image=get(["docker", "image", "inspect", "a2p2full", "--format", "{{.Id}}"]),
                docker=get(["docker","version","--format","{{.Server.Version}}"]),
                cpu=platform.processor(), host=platform.platform(),
                packages=get(CMD+["pip","freeze"]).splitlines(),
                java=get(CMD+["java","--version"]), hdfs="apache/hadoop:3.4.1",
                cpu_limit=4, memory_GiB=5, hdfs_per_node=dict(cpu=1, memory_MiB=640),
                polars_threads=4, blas_threads=1, hdfs_nodes=4, replication=2,
                orders=[list(ORDER), list(reversed(ORDER))])
    if env.exists() and json.loads(env.read_text()) != info:
        raise ValueError("Changed environment")
    env.write_text(json.dumps(info, indent=2)+"\n")
    for num, order in enumerate([ORDER, ORDER[::-1]], 1):
        for name in ["normal", "stress"]:
            for engine in order:
                path = OUT/"raw"/f"{engine}-{name}-{num}.json"
                if path.exists():
                    continue
                print("START", path, flush=True)
                start = time.monotonic()
                proc = subprocess.run(CMD+["python","-m","scripts.phase2_run",name,engine,str(num)])
                if not path.exists():
                    path.write_text(json.dumps(dict(engine=engine, workload=name, run=num, ok=False,
                        error=f"Container exit {proc.returncode}", wall_s=time.monotonic()-start)))
                if proc.returncode:
                    raise SystemExit("Preserved failed run. Inspect before resuming.")
    subprocess.run([sys.executable, "-m", "scripts.phase2_summary"], check=True)


if __name__ == "__main__":
    run()
