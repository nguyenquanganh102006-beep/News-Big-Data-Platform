"""Phase 0.2 measurement contract. No production imports or technology adapters."""
from hashlib import sha256
import json
import math
from pathlib import Path
import platform
from threading import Event, Lock, Thread
from time import perf_counter

import psutil


def digest(rows):
    """Order-independent multiset of logical JSON rows, preserving duplicates."""
    values = sorted(sha256(json.dumps(row, sort_keys=True, allow_nan=False,
                                      separators=(",", ":")).encode()).digest()
                    for row in rows)
    return {"rows": len(values), "sha256": sha256(b"".join(values)).hexdigest()}


def _size(root):
    root = Path(root)
    if not root.is_dir():
        raise ValueError("storage must return an existing isolated directory")
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


class Meter:
    """Report completions after durable writes or returned queries."""

    def __init__(self):
        self.completed = self.by_target = self.by_300 = 0
        self.latencies = []
        self.lock = Lock()
        self.start = perf_counter()

    def record(self, latency_ms, count=1):
        if latency_ms is None or not math.isfinite(latency_ms) or latency_ms < 0:
            raise ValueError("invalid latency")
        self._add(count, latency_ms)

    def progress(self, count=1):
        self._add(count, None)

    def _add(self, count, latency):
        if type(count) is not int or count < 1:
            raise ValueError("count must be a positive integer")
        with self.lock:
            self.completed += count
            elapsed = perf_counter() - self.start
            if elapsed <= 300:
                self.by_300 += count
            if elapsed <= 600:
                self.by_target += count
            if latency is not None:
                self.latencies.extend([latency] * count)

    def metrics(self, seconds, unit):
        values = sorted(self.latencies)
        result = {"processing_s": seconds, "completed": self.completed,
                  "completed_by_300s": self.by_300, "completed_by_600s": self.by_target, "over_target": seconds > 600,
                  unit + "_per_s": self.completed / seconds if seconds else None,
                  "latency_samples": len(values)}
        for p in (50, 95, 99):
            result[f"p{p}_ms"] = values[math.ceil(len(values) * p / 100) - 1] if values else None
        if unit == "queries" and len(values) == self.completed:
            result.update({f"q{i}_ms": v for i, v in enumerate(self.latencies, 1)})
        return result


class _Sampler:
    """Sample runner and descendants. CPU percent is in single-core units."""

    def __init__(self, extra_pids):
        self.roots = [psutil.Process(), *(psutil.Process(pid) for pid in extra_pids)]
        self.previous = {}
        self.peak = self.cpu = self.missed = 0
        self.stop = Event()
        self.worker = Thread(target=self._loop, daemon=True)

    def _loop(self):
        while not self.stop.wait(0.2):
            self.sample()

    def sample(self):
        processes = set(self.roots)
        for proc in self.roots:
            try:
                processes.update(proc.children(recursive=True))
            except psutil.Error:
                self.missed += 1
        total = 0
        for proc in processes:
            try:
                with proc.oneshot():
                    times = proc.cpu_times()
                    total += proc.memory_info().rss
                current = times.user + times.system
                # A child first seen after baseline was started during processing.
                self.cpu += max(0, current - self.previous.get(proc, 0))
                self.previous[proc] = current
            except psutil.Error:
                self.missed += 1
        self.peak = max(self.peak, total)


def _measure(i, run, unit, initialize, prepare, process, outputs, storage, cleanup, extra_pids):
    metrics = run["metrics"]
    start = perf_counter()
    env = initialize(i)
    metrics["init_s"] = perf_counter() - start
    try:
        start = perf_counter()
        run["initial"] = digest(prepare(env))
        metrics["prepare_s"] = perf_counter() - start
        metrics["initial_bytes"] = _size(storage(env))
        sampler = _Sampler(extra_pids(env))
        sampler.sample()
        sampler.cpu = 0
        sampler.worker.start()
        meter = Meter()
        try:
            process(env, meter)
        finally:
            seconds = perf_counter() - meter.start
            sampler.stop.set()
            sampler.worker.join()
            sampler.sample()
            metrics.update(meter.metrics(seconds, unit))
            metrics.update(cpu_s=sampler.cpu, cpu_percent=100 * sampler.cpu / seconds if seconds else None,
                           peak_rss_bytes=sampler.peak, sampling_errors=sampler.missed)
            metrics["final_bytes"] = _size(storage(env))
            metrics["delta_bytes"] = metrics["final_bytes"] - metrics["initial_bytes"]
        run["output"] = digest(outputs(env))
    finally:
        cleanup(env)


def _summary(runs):
    a, b = (r["metrics"] for r in runs)
    return {key: {"mean": (x + b[key]) / 2, "abs_diff": abs(x - b[key])}
            for key, x in a.items() if type(x) in (int, float) and b.get(key) is not None}


def run_pair(*, technology, scenario, manifest, config, expected, initialize, prepare,
             process, outputs, storage, report, cleanup=lambda env: None, extra_pids=lambda env: ()):
    """Run both attempts once, even after a failure. Return the persisted report.

    Callers verify the dataset before each attempt. prepare and outputs yield
    logical JSON records with stable business keys and sorted member lists.
    process must wait for acknowledgements. Only this callback is timed as work.
    """
    raw = Path(config).read_bytes()
    settings = json.loads(raw.decode("utf-8-sig"))
    if (settings["runs"] != 2 or settings["target_seconds"] != 600
            or type(expected) is not int or expected <= 0
            or expected != settings["scenarios"][scenario]["expected"]):
        raise ValueError("invalid run contract")
    reference = json.loads(Path(manifest).read_bytes())
    if reference["config_sha256"] != sha256(raw).hexdigest():
        raise ValueError("config does not match the frozen dataset")
    contract = dict(scenario=scenario, expected=expected, manifest_sha256=sha256(Path(manifest).read_bytes()).hexdigest(),
                    config_sha256=sha256(raw).hexdigest(), platform=platform.platform(),
                    cpu=platform.processor(), logical_cores=psutil.cpu_count(), ram_bytes=psutil.virtual_memory().total)
    runs = []
    result = dict(technology=technology, contract=contract, runs=runs, valid=False)
    unit = "queries" if scenario == "serving" else "articles"
    path = Path(report)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf8") as stream:
        for i in (1, 2):
            run = {"run": i, "metrics": {}}
            runs.append(run)
            try:
                _measure(i, run, unit, initialize, prepare, process, outputs, storage, cleanup, extra_pids)
                run["status"] = "ok" if run["metrics"]["completed"] == expected else "count_mismatch"
            except Exception as exc:
                run["status"] = "error"
                run["error"] = f"{type(exc).__name__}: {exc}"
            if i == 2:
                for key in ("initial", "output"):
                    result[key + "_equal"] = key in runs[0] and runs[0][key] == run.get(key)
                result["valid"] = (all(r["status"] == "ok" for r in runs)
                                   and result["initial_equal"] and result["output_equal"])
                result["summary"] = _summary(runs)
            stream.seek(0)
            json.dump(result, stream, ensure_ascii=False, allow_nan=False, indent=2)
            stream.truncate()
            stream.flush()
    return result


def compare(left, right):
    """Reject incomparable runs. Return whether both technologies agree."""
    a, b = (json.loads(Path(p).read_text(encoding="utf8")) for p in (left, right))
    if (not a["valid"] or not b["valid"] or a["contract"] != b["contract"]
            or a["runs"][0]["initial"] != b["runs"][0]["initial"]):
        raise ValueError("incomplete, inconsistent or incomparable benchmark reports")
    return a["runs"][0]["output"] == b["runs"][0]["output"]
