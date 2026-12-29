"""Offline disk and worker memory faults. No cluster credentials or host mounts.

Run python -m phase7.resource_probe --output data_artifacts/phase7-resources.json.
Each probe uses its own small disposable container. The real Medallion writer
uses an atomic local tmpfs adapter instead of WebHDFS. The survivor reads the
last committed manifest and replays the interrupted observation twice.
"""
import argparse
from datetime import datetime, timezone
import inspect
import json
from pathlib import Path
import subprocess
import time


IMAGE = "a2phase7-apps:verified-candidate"


def worker(mode):
    import errno
    import json
    import os
    from pathlib import Path
    import sys

    from phase7.storage import Medallion

    root = Path("/probe")
    fill = root / "fill"
    day = "2026-01-01"
    initial = [{"id": 1, "title": "checkpoint"}]
    pending = [{"id": 2, "title": "replay"}]

    class Files:
        fault = None

        def files(self, key):
            return sorted(str(p.relative_to(root)) for p in (root / key).rglob("*") if p.is_file())

        def read(self, key):
            return (root / key).read_bytes()

        def publish(self, key, content):
            target = root / key
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                if target.read_bytes() != content:
                    raise ValueError("Conflicting replay")
                return
            temp = target.with_suffix(".staging")
            if self.fault and key.endswith(".manifest.json"):
                print("before-manifest", flush=True)
                if self.fault == "oom":
                    # Keep the supervisor alive to inspect and replay this same tmpfs.
                    Path("/proc/self/oom_score_adj").write_text("1000")
                    blocks = []
                    for _ in range(140):
                        blocks.append(bytearray(1024 * 1024))
                    raise RuntimeError("Expected a cgroup OOM kill")
                free = os.statvfs(root)
                with fill.open("wb") as out:
                    os.posix_fallocate(out.fileno(), 0, free.f_bavail * free.f_frsize)
                print("full-tmpfs", flush=True)
            temp.write_bytes(content)
            temp.replace(target)

    files = Files()
    store = Medallion(files)

    def visible():
        return sorted(row["id"] for _, m in store.manifests("bronze") for row in store.rows(m))

    if mode == "recover":
        fill.unlink(missing_ok=True)
        before = visible()
        if before != [1] or len(list(root.rglob("*.orc"))) != 2:
            raise RuntimeError("Checkpoint or staged ORC did not survive")
        store.publish("bronze", day, "pending", pending)
        store.publish("bronze", day, "pending", pending)
        after = visible()
        if after != [1, 2]:
            raise RuntimeError("Duplicate or missing observation after replay")
        print(json.dumps({"visible_after_fault": before, "visible_after_two_replays": after}))
        return
    store.publish("bronze", day, "initial", initial)
    files.fault = mode
    try:
        store.publish("bronze", day, "pending", pending)
    except OSError as exc:
        if mode != "enospc" or exc.errno != errno.ENOSPC or not fill.exists():
            raise
        print("ENOSPC", flush=True)
        return
    raise RuntimeError("Fault did not interrupt publication")


def supervise(source, mode):
    import json
    import os
    from pathlib import Path
    import signal
    import subprocess
    import sys
    import time

    cgroup = Path("/sys/fs/cgroup")
    limit = int((cgroup / "memory.max").read_text())
    disk = os.statvfs("/probe")
    capacity = disk.f_blocks * disk.f_frsize
    if not 0 < limit <= 128 * 1024**2 or not 0 < capacity <= 4 * 1024**2:
        raise RuntimeError("Unsafe probe limits")

    def kills():
        return int(dict(line.split() for line in (cgroup / "memory.events").read_text().splitlines())["oom_kill"])

    def run(action):
        return subprocess.run([sys.executable, "-c", source, action], text=True,
                              stdout=subprocess.PIPE, timeout=45)

    baseline = kills()
    fault = run(mode)
    observed = kills() - baseline
    expected = (-signal.SIGKILL, 1) if mode == "oom" else (0, 0)
    if (fault.returncode, observed) != expected or "before-manifest" not in fault.stdout.splitlines():
        raise RuntimeError(f"Unexpected worker status {fault.returncode}, OOM kills {observed}")
    if mode == "enospc" and not {"full-tmpfs", "ENOSPC"}.issubset(fault.stdout.splitlines()):
        raise RuntimeError("No ENOSPC evidence")
    start = time.monotonic()
    recovery = run("recover")
    recovery.check_returncode()
    print(json.dumps({"fault": mode, "worker_exit": fault.returncode, "oom_kills": observed,
                      "errno": "ENOSPC" if mode == "enospc" else None, "memory_limit_bytes": limit,
                      "tmpfs_bytes": capacity, "recovery_seconds": time.monotonic() - start,
                      **json.loads(recovery.stdout)}))


def probe(mode):
    if mode not in {"enospc", "oom"}:
        raise ValueError("Unknown fault")
    source = inspect.getsource(worker) + "\nimport sys\nworker(sys.argv[1])"
    command = inspect.getsource(supervise) + f"\nsupervise({source!r}, {mode!r})"
    created = subprocess.run([
        "docker", "create", "--pull", "never", "--network", "none", "--read-only",
        "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--memory", "128m", "--memory-swap", "128m", "--cpus", "0.5", "--pids-limit", "32",
        "--tmpfs", "/probe:rw,noexec,nosuid,nodev,size=4m", "--env", "TMPDIR=/probe",
        IMAGE, "python", "-c", command,
    ], capture_output=True, text=True, timeout=30)
    if created.returncode:
        raise RuntimeError(created.stderr)
    container = created.stdout.strip()
    try:
        started = time.monotonic()
        result = subprocess.run(["docker", "start", "-a", container], text=True,
                                stdout=subprocess.PIPE, timeout=110, check=True)
        return {**json.loads(result.stdout), "elapsed_seconds": time.monotonic() - started}
    finally:
        subprocess.run(["docker", "rm", "-f", container], stdout=subprocess.PIPE, timeout=30, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = {"image": IMAGE, "started": datetime.now(timezone.utc).isoformat(),
              "scope": "Isolated cgroup v2 and tmpfs Medallion publication. No live HDFS or MongoDB.",
              "probes": [probe("enospc"), probe("oom")]}
    result = json.dumps(report, indent=2)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as handle:
            handle.write(result + "\n")
    print(result)


if __name__ == "__main__":
    main()
