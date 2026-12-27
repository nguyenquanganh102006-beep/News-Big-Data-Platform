"""Measure the whole processor cgroup, including JVMs and Python children."""
from pathlib import Path
from threading import Event, Thread
from time import monotonic

from phase3.analysis import STAGES, messages as samples, percentile


CG = Path("/sys/fs/cgroup")


def _sample():
    cpu = dict(line.split() for line in (CG / "cpu.stat").read_text().splitlines())
    mem = dict(line.split() for line in (CG / "memory.stat").read_text().splitlines())
    used = int((CG / "memory.current").read_text()) - int(mem["inactive_file"])
    return monotonic(), int(cpu["usage_usec"]) / 1e6, max(0, used) / 2**20


def _io():
    counters = [pair.split("=") for line in (CG / "io.stat").read_text().splitlines()
                for pair in line.split()[1:]]
    # Include loopback (e.g. Python/JVM transfers). Keep TX and RX separate.
    net = [line.split(":", 1)[1].split() for line in Path("/proc/net/dev").read_text().splitlines()[2:]]
    return dict(disk_read_bytes=sum(int(v) for k, v in counters if k == "rbytes"),
                disk_write_bytes=sum(int(v) for k, v in counters if k == "wbytes"),
                rx_bytes=sum(int(fields[0]) for fields in net),
                tx_bytes=sum(int(fields[8]) for fields in net))


class Monitor:
    def __init__(self, interval=.2):
        quota, period = (CG / "cpu.max").read_text().split()
        if quota == "max":
            raise RuntimeError("Run in the processor container with its CPU quota")
        self.cores = int(quota) / int(period)
        self.interval = interval
        self.stop = Event()
        self.initial_io = _io()
        self.points = [_sample()]
        self.worker = Thread(target=self._loop, daemon=True)
        self.worker.start()

    def _loop(self):
        while not self.stop.wait(self.interval):
            self.points.append(_sample())

    def finish(self):
        self.stop.set()
        self.worker.join()
        self.points.append(_sample())
        io = {k: v - self.initial_io[k] for k, v in _io().items()}
        elapsed = self.points[-1][0] - self.points[0][0]
        cpu = self.points[-1][1] - self.points[0][1]
        area = 0
        peak = 0
        for a, b in zip(self.points, self.points[1:]):
            dt = b[0] - a[0]
            if dt > 0:
                peak = max(peak, 100 * (b[1]-a[1]) / (dt*self.cores))
                area += dt * (a[2]+b[2])/2
        return dict(cpu_avg=100*cpu/(elapsed*self.cores), cpu_peak=peak,
                    cpu_seconds=cpu, ram_avg=area/elapsed, ram_peak=max(x[2] for x in self.points),
                    monitor_seconds=elapsed, resource_samples=len(self.points), **io)


def summarize(messages, duration):
    """Per-message nearest-rank percentiles in ms. Missing observations stay null."""
    result = {"output_throughput": len(messages)/duration if messages and duration > 0 else None}
    for field in STAGES:
        observations = samples([{"messages": messages}], field)
        for p in (50, 95, 99):
            result[f"{field}_p{p}"] = percentile(observations, p)
    return result
