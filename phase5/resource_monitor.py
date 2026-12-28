"""Combined cgroup v2 counters for the client and the active broker."""
import json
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
    def io_total(field):
        # A partial device row is not evidence of zero bytes.
        if any(field not in row for row in io):
            return None
        return sum(int(row[field]) for row in io)

    return {
        "cores": int(quota) / int(period),
        "limit": int(raw["memory.max"]),
        "swap_limit": int(raw["memory.swap.max"]),
        "cpu": int(cpu["usage_usec"]) / 1e6,
        "throttled": int(cpu["throttled_usec"]),
        "memory": int(raw["memory.current"]),
        "swap": int(raw["memory.swap.current"]),
        "oom": int(events["oom"]),
        "read": io_total("rbytes"),
        "write": io_total("wbytes"),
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
                raise TimeoutError("No Phase 5 server cgroup response")
            data.extend(os.read(response.fileno(), 65536))
    parts = data.decode().split("@")[1:-1]
    return _parse(dict(part.rstrip().partition("\n")[::2] for part in parts))


_LOCK = threading.Lock()
_RESTARTS = 0


def _request(action):
    folder = Path("/control")
    token = uuid.uuid4().hex
    tmp = folder/(token+".tmp")
    tmp.write_text(action)
    tmp.rename(folder/(token+".request"))
    answer = folder/(token+".answer")
    until = time.monotonic()+150
    while not answer.exists():
        if time.monotonic()>until:
            raise TimeoutError("Broker control timeout")
        time.sleep(.05)
    return json.loads(answer.read_bytes())


def restart_broker():
    """Only the host resolves the selected broker's ID. Return kill-to-healthy s."""
    global _RESTARTS
    with _LOCK:
        seconds = _request("restart")
        _RESTARTS += 1
        return seconds


def storage_bytes():
    """Disk blocks allocated to the active broker's data directory."""
    return _request("storage")


def _sample():
    with _LOCK:
        broker = _server()
        client = _parse({name:(CGROUP/name).read_text() for name in COUNTERS})
        both = {key:None if value is None or broker[key] is None else value+broker[key]
                for key,value in client.items()}
        if (both["cores"]!=int(os.environ["PHASE5_CPU"]) or both["swap_limit"] or
                both["limit"]!=int(os.environ["PHASE5_RAM_BYTES"]) or
                broker["cores"]!=int(os.environ["PHASE5_BROKER_CPU"])):
            raise RuntimeError("Unexpected Phase 5 cgroup limits")
        # Client interface totals only. Counting both ends doubles traffic.
        network = [line.split(":")[1].split() for line in Path("/proc/net/dev").read_text().splitlines()
                   if ":" in line and line.split(":")[0].strip()!="lo"]
        both.update(rx=sum(int(n[0]) for n in network), tx=sum(int(n[8]) for n in network),
                    restarts=_RESTARTS, time=time.monotonic(),
                    broker_cpu=broker["cpu"], broker_memory=broker["memory"],
                    client_memory=client["memory"], client_cpu=client["cpu"])
        return both


class Monitor:
    """Measure one job. Discontinuous broker counters stay unavailable across a kill."""
    def __init__(self,interval=.2):
        self.interval = interval
        self.samples = [_sample()]
        self.stop = threading.Event()
        self.error = None
        self.thread = threading.Thread(target=self._poll,daemon=True)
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
        # The deliberate Q6 restart already makes disk deltas across cgroups N/A.
        restarted = points[-1]["restarts"]!=points[0]["restarts"]
        if not restarted and any(p[k] is None for p in points for k in ("read","write")):
            raise RuntimeError("Incomplete cgroup I/O counters without a broker restart")
        delta = {k:points[-1][k]-points[0][k] for k in points[0]
                 if not (restarted and k in ("read","write"))}
        span = delta["time"]
        samples = list(zip(points,points[1:]))
        stats = dict(resource_samples=len(points),resource_seconds=span,
                     broker_restarts=delta["restarts"],rx_bytes=delta["rx"],tx_bytes=delta["tx"],
                     client_cpu_seconds=delta["client_cpu"],
                     client_memory_peak_bytes=max(p["client_memory"] for p in points),
                     broker_memory_peak_bytes=max(p["broker_memory"] for p in points),
                     memory_peak_bytes=max(p["memory"] for p in points),
                     memory_growth_bytes=delta["memory"],
                     swap_peak_bytes=max(p["swap"] for p in points))
        if delta["restarts"]:
            return dict(stats, **dict.fromkeys(("cpu_avg_cores","cpu_peak_cores","cpu_seconds",
                        "broker_cpu_seconds","disk_read_bytes","disk_write_bytes","oom_events",
                        "throttled_us","memory_avg_bytes")))
        if min(delta[k] for k in ("cpu","throttled","oom","read","write"))<0:
            raise RuntimeError("Unexpected cgroup reset")
        return dict(stats,cpu_avg_cores=delta["cpu"]/span,cpu_seconds=delta["cpu"],
                    broker_cpu_seconds=delta["broker_cpu"],
                    cpu_peak_cores=max((b["cpu"]-a["cpu"])/(b["time"]-a["time"]) for a,b in samples),
                    memory_avg_bytes=sum((b["memory"]+a["memory"])*(b["time"]-a["time"])/2
                                         for a,b in samples)/span,
                    disk_read_bytes=delta["read"],disk_write_bytes=delta["write"],
                    oom_events=delta["oom"],throttled_us=delta["throttled"])
