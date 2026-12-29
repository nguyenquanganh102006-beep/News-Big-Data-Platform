"""Phase 7.7 host-side Docker, NameNode and Flink telemetry.

Run with the Docker Python SDK. Never start, stop or reconfigure a service.
CPU and I/O are cumulative Linux counters. Difference within the same container
and start time only. Working set excludes inactive file cache. The optional
cgroup probe runs a read-only shell inside each container once per minute
(--cgroup-interval 0 disables it). Its memory peak covers the container lifetime,
not just the benchmark. A missing metric is unknown, not zero.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import time
from urllib.request import urlopen


def utc():
    return datetime.now(timezone.utc).isoformat()


def get(url):
    with urlopen(url, timeout=3) as response:
        return json.load(response)


def namenode(url):
    def bean(name):
        return get(f"{url}/jmx?qry={name}")["beans"][0]

    ns = bean("Hadoop:service=NameNode,name=FSNamesystem")
    info = bean("Hadoop:service=NameNode,name=NameNodeInfo")
    memory = bean("java.lang:type=Memory")
    return {
        "namespace_entries": ns["FilesTotal"],  # includes directories
        "under_construction": ns["NumFilesUnderConstruction"],
        "blocks": ns["BlocksTotal"],
        "under_replicated": ns["UnderReplicatedBlocks"],
        "name_dir_bytes": json.loads(info["NameDirSize"]),
        "heap_bytes": memory["HeapMemoryUsage"]["used"],
        "dfs_used_bytes": ns["CapacityUsed"],
    }


def flink(url):
    jobs = []
    metrics = ("backPressuredTimeMsPerSecond,busyTimeMsPerSecond,idleTimeMsPerSecond,"
               "numRecordsInPerSecond,numRecordsOutPerSecond")
    for job in get(url + "/jobs/overview")["jobs"]:
        if job["state"] not in ("RUNNING", "RESTARTING"):
            continue
        base = f"{url}/jobs/{job['jid']}"
        checkpoints = get(base + "/checkpoints")
        record = {
            "job_id": job["jid"], "state": job["state"],
            "checkpoints": checkpoints["counts"],
            "last_completed": checkpoints["latest"].get("completed"),
            "vertices": [],
        }
        jobs.append(record)
        for vertex in get(base)["vertices"]:
            # /backpressure has been deprecated in Flink 1.20.
            rows = get(f"{base}/vertices/{vertex['id']}/subtasks/metrics?get={metrics}")
            record["vertices"].append({
                "id": vertex["id"], "name": vertex["name"], "parallelism": vertex["parallelism"],
                "subtasks": {
                    row["id"]: {key: row[key] if isinstance(row.get(key), (int, float))
                                and math.isfinite(row[key]) else None for key in ("avg", "max")}
                    for row in rows
                },
            })
    return jobs


def counters(stats):
    cpu, memory = stats["cpu_stats"], stats["memory_stats"]
    throttle = cpu.get("throttling_data", {})
    pages = memory.get("stats", {})
    inactive = pages.get("total_inactive_file", pages.get("inactive_file", 0))
    disks = stats.get("blkio_stats", {}).get("io_service_bytes_recursive")
    networks = stats.get("networks")

    def disk(operation):
        if disks is not None:
            return sum(row["value"] for row in disks if row["op"].lower() == operation)

    def net(key):
        if networks is not None:
            return sum(row[key] for row in networks.values())

    return {
        "read_at": stats["read"], "cpu_ns": cpu["cpu_usage"]["total_usage"],
        "periods": throttle.get("periods"), "throttled_periods": throttle.get("throttled_periods"),
        "throttled_ns": throttle.get("throttled_time"),
        "memory_bytes": memory["usage"], "memory_limit_bytes": memory["limit"],
        "working_set_bytes": max(0, memory["usage"] - inactive),
        "major_faults": pages.get("pgmajfault"), "page_faults": pages.get("pgfault"),
        "disk_read_bytes": disk("read"), "disk_write_bytes": disk("write"),
        "rx_bytes": net("rx_bytes"), "tx_bytes": net("tx_bytes"),
    }


def cgroup(container):
    # The Docker stats endpoint omits swap.current and peak on cgroup v2.
    code, output = container.exec_run(["sh", "-c", """
        cd /sys/fs/cgroup || exit 1
        for field in memory.peak memory.swap.current; do
            if [ -r "$field" ]; then read -r value < "$field"; echo "$field $value"; fi
        done
        if [ -r memory.events ]; then
            while read -r key value; do echo "$key $value"; done < memory.events
        fi
    """])
    if code:
        raise RuntimeError(f"cgroup read exited {code}")
    return {key: int(value) for key, value in (line.split() for line in output.decode().splitlines())}


def observe(item, previous, probe):
    item.reload()
    state = item.attrs["State"]
    row = {
        "id": item.short_id, "service": item.labels.get("com.docker.compose.service"),
        "started_at": state["StartedAt"], "status": state["Status"], "oom_killed": state["OOMKilled"],
        "restarts": item.attrs["RestartCount"],
        "cpu_limit_cores": item.attrs["HostConfig"]["NanoCpus"] / 1e9 or None,
    }
    if not state["Running"]:
        return row
    row.update(counters(item.stats(stream=False, one_shot=True)))
    if previous and previous["started_at"] == row["started_at"] and "cpu_ns" in previous:
        # Parse only microseconds to support Python 3.10 Docker timestamps.
        def timestamp(value):
            base, _, decimal = value.rstrip("Z").partition(".")
            return datetime.fromisoformat(base + "." + decimal.ljust(6, "0")[:6])
        seconds = (timestamp(row["read_at"]) - timestamp(previous["read_at"])).total_seconds()
        delta = row["cpu_ns"] - previous["cpu_ns"]
        if seconds > 0 and delta >= 0:
            row["cpu_cores"] = delta / 1e9 / seconds
    if probe:
        try:
            row["cgroup_v2"] = cgroup(item)
        except Exception as exc:
            row["cgroup_error"] = type(exc).__name__
    return row


def sample(client, project, previous, probe):
    started = time.monotonic()
    result = {"at": utc(), "project": project, "containers": {}, "errors": {}}
    items = client.containers.list(all=True, sparse=True,
                                   filters={"label": f"com.docker.compose.project={project}"})
    if not items:
        raise RuntimeError("No containers for project")
    with ThreadPoolExecutor(max_workers=8) as pool:
        tasks = {}
        for item in items:
            # sparse list returns Names; reload() changes the shape of attrs.
            name = item.attrs["Names"][0].lstrip("/")
            ports = item.attrs.get("Ports") or []
            tasks[name] = pool.submit(observe, item, previous.get(name), probe)
            for port in ports:
                if port.get("IP") not in ("127.0.0.1", "0.0.0.0") or "PublicPort" not in port:
                    continue
                endpoint = f"http://127.0.0.1:{port['PublicPort']}"
                if port["PrivatePort"] == 9870:
                    tasks["namenode"] = pool.submit(namenode, endpoint)
                elif port["PrivatePort"] == 8081:
                    tasks["flink"] = pool.submit(flink, endpoint)
        for name, task in tasks.items():
            try:
                target = result if name in ("namenode", "flink") else result["containers"]
                target[name] = task.result()
            except Exception as exc:
                # A fault test can interrupt individual probes mid-sample.
                result["errors"][name] = type(exc).__name__
    result["sample_seconds"] = time.monotonic() - started
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="a2phase7")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--interval", type=float, default=5)
    parser.add_argument("--duration", type=float, required=True)
    parser.add_argument("--cgroup-interval", type=float, default=60)
    args = parser.parse_args()
    if not all(math.isfinite(x) for x in (args.interval, args.duration, args.cgroup_interval)) or (
            min(args.interval, args.duration) <= 0 or args.cgroup_interval < 0):
        parser.error("Expected positive interval and duration, nonnegative cgroup interval")
    import docker
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with closing(docker.from_env(timeout=5)) as client, args.output.open("x", encoding="utf8") as out:
        info = client.info()
        machine = {k: info.get(k) for k in ("NCPU", "MemTotal", "ServerVersion", "CgroupVersion")}
        previous = {}
        start = time.monotonic()
        next_probe = start
        while time.monotonic() - start < args.duration:
            now = time.monotonic()
            probe = args.cgroup_interval > 0 and now >= next_probe
            if probe:
                next_probe = now + args.cgroup_interval
            row = sample(client, args.project, previous, probe)
            row["machine"] = machine
            previous = row["containers"]
            print(json.dumps(row, allow_nan=False, separators=(",", ":")), file=out, flush=True)
            time.sleep(max(0, min(now + args.interval, start + args.duration) - time.monotonic()))


if __name__ == "__main__":
    main()
