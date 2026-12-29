"""Combined cgroup v2 counters for the client and its one optional DB service."""
import os
from pathlib import Path
import select
import threading
import time
import uuid


CGROUP = Path("/sys/fs/cgroup")
COUNTERS = ("cpu.max", "memory.max", "memory.swap.max", "cpu.stat",
            "memory.current", "memory.swap.current", "memory.events", "io.stat")


def _parse(raw):
    quota, period = raw["cpu.max"].split()
    cpu = dict(line.split() for line in raw["cpu.stat"].splitlines())
    events = dict(line.split() for line in raw["memory.events"].splitlines())
    io = [dict(pair.split("=") for pair in line.split()[1:])
          for line in raw["io.stat"].splitlines() if line.strip()]
    return {
        "cores": int(quota) / int(period),
        "limit": int(raw["memory.max"]),
        "swap_limit": int(raw["memory.swap.max"]),
        "cpu": int(cpu["usage_usec"]) / 1e6,
        "throttled": int(cpu["throttled_usec"]),
        "memory": int(raw["memory.current"]),
        "swap": int(raw["memory.swap.current"]),
        "oom": int(events["oom"]),
        "read": sum(int(row["rbytes"]) for row in io),
        "write": sum(int(row["wbytes"]) for row in io),
    }


def _server():
    # The server helper reads its private cgroup on demand, including the
    # boundaries of short repetitions. An unavailable helper invalidates the run.
    token = uuid.uuid4().hex
    with open("/meter/response", "r+b", buffering=0) as response, \
         open("/meter/request", "r+b", buffering=0) as request:
        request.write((token+"\n").encode())
        end = time.monotonic()+2
        data = bytearray()
        marker = ("@end "+token+"\n").encode()
        while not data.endswith(marker):
            if not select.select([response], [], [], max(0, end-time.monotonic()))[0]:
                raise TimeoutError("No Phase 4 server cgroup response")
            data.extend(os.read(response.fileno(), 65536))
    parts = data.decode().split("@")[1:-1]
    return _parse(dict(part.rstrip().partition("\n")[::2] for part in parts))


def _sample():
    point = _parse({name: (CGROUP/name).read_text() for name in COUNTERS})
    if os.environ["PHASE4_DB"] != "duckdb":
        for key, value in _server().items():
            point[key] += value
    if (point["cores"] != int(os.environ["PHASE4_CPU"]) or point["swap_limit"]
            or point["limit"] != int(os.environ["PHASE4_RAM_BYTES"])):
        raise RuntimeError("Unexpected aggregate database plus runner cgroup limits")
    point["time"] = time.monotonic()
    return point


class Monitor:
    """Call finish even after errors. Peaks are sampled including page cache."""

    def __init__(self, interval=.2):
        self.interval = interval
        self.samples = [_sample()]
        self.stop = threading.Event()
        self.error = None
        self.thread = threading.Thread(target=self._poll, daemon=True)
        self.thread.start()

    def _poll(self):
        try:
            while not self.stop.wait(self.interval):
                self.samples.append(_sample())
        except Exception as exc:
            self.error = exc

    def finish(self):
        self.stop.set()
        self.thread.join()
        if self.error:
            raise self.error
        self.samples.append(_sample())
        points = self.samples
        delta = {key: points[-1][key]-points[0][key] for key in points[0]}
        if min(delta[k] for k in ("cpu", "throttled", "oom", "read", "write")) < 0:
            raise RuntimeError("Cgroup counter reset during measurement")
        return dict(cpu_avg_cores=delta["cpu"]/delta["time"],
                    cpu_peak_cores=max((b["cpu"]-a["cpu"])/(b["time"]-a["time"])
                                       for a,b in zip(points,points[1:])),
                    cpu_seconds=delta["cpu"], memory_peak_bytes=max(p["memory"] for p in points),
                    disk_read_bytes=delta["read"], disk_write_bytes=delta["write"],
                    swap_peak_bytes=max(p["swap"] for p in points), oom_events=delta["oom"],
                    throttled_us=delta["throttled"], resource_samples=len(points),
                    resource_seconds=delta["time"])
