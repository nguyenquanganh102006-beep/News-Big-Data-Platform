"""Process-local, bounded baseline counters. Only the single runtime writer records."""

from collections import Counter, deque
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from math import ceil
from time import perf_counter, process_time, time

from .config import atomic_json

_active = ContextVar("a2_metrics", default=None)
_observer = ContextVar("a2_stage_observer", default=None)
STAGES = (
    "bronze_read",
    "kafka_producer",
    "kafka_consumer",
    "normalization",
    "content_dedup",
    "filtering",
    "extraction",
    "matching",
    "aggregation",
    "silver_write",
    "gold_write",
    "serving",
    "publication",
    "text_model",
)


@contextmanager
def observe_stages(observer):
    """Opt in to external timings within the current execution context only."""
    token = _observer.set(observer)
    try:
        yield
    finally:
        _observer.reset(token)


@contextmanager
def stage(name, rows=0):
    observer = _observer.get()
    if observer is None:
        with _record(name, rows):
            yield
        return
    with observer(name) as metrics, _record(name, rows):
        metrics["rows"] = rows
        yield


@contextmanager
def _record(name, rows):
    m = _active.get()
    if m is None:
        yield
        return
    start = perf_counter()
    m.stack.append(0.0)
    try:
        yield
    finally:
        elapsed = perf_counter() - start
        m.seconds[name] += elapsed - m.stack.pop()
        m.rows[name] += rows
        if m.stack:
            m.stack[-1] += elapsed


def measured(name, fn, *args, **kwargs):
    with stage(name, 1):
        return fn(*args, **kwargs)


def observe(**values):
    m = _active.get()
    if m is not None:
        m.extra.update(values)


def operation(fn):
    @wraps(fn)
    def run(runtime, *args, **kwargs):
        metrics = getattr(runtime, "metrics", None)
        if metrics is None:
            return fn(runtime, *args, **kwargs)
        token = _active.set(metrics)
        try:
            return fn(runtime, *args, **kwargs)
        finally:
            _active.reset(token)

    return run


class Metrics:
    def __init__(self, path):
        self.path = path
        self.start, self.cpu = perf_counter(), process_time()
        self.rows, self.seconds = Counter(), Counter()
        self.extra, self.stack = {}, []
        self.timestamps, self.latencies = deque(maxlen=10000), deque(maxlen=10000)
        self.messages = self.changed = 0
        self.batch_span = None
        self.wait_ms = deque(maxlen=10000)

    def received(self, records, stats):
        self.messages += len(records)
        self.changed += stats["inserted"] + stats["updated"]
        for record in records:
            stamp = getattr(record, "timestamp", None)
            if stamp and stamp > 0:
                self.timestamps.append(stamp)
                if self.batch_span:
                    start, end = self.batch_span
                    if start <= stamp <= end:
                        self.wait_ms.append(end - stamp)

    def published(self):
        now = time() * 1000
        self.latencies.extend(max(0, now - stamp) for stamp in self.timestamps)
        self.timestamps.clear()

    def save(self, lag):
        samples = sorted(self.latencies)
        elapsed = perf_counter() - self.start

        def percentile(p):
            return round(samples[ceil(len(samples) * p) - 1], 2) if samples else None

        cpu = process_time() - self.cpu
        result = dict(
            elapsed_s=round(elapsed, 4),
            messages=self.messages,
            changed_articles=self.changed,
            articles_per_second=round(self.changed / elapsed, 3),
            kafka_lag=lag,
            batch_arrivals=len(self.wait_ms),
            max_batch_wait_ms=round(max(self.wait_ms, default=0), 2),
            latency_samples=len(samples),
            p50_ms=percentile(0.5),
            p95_ms=percentile(0.95),
            cpu_seconds=round(cpu, 3),
            cpu_percent=round(100 * cpu / elapsed, 2),
            stages={
                name: dict(seconds=round(self.seconds[name], 6), rows=self.rows[name])
                for name in STAGES
            },
            **self.extra,
        )
        try:
            import psutil

            result["rss_mb"] = round(psutil.Process().memory_info().rss / 2**20, 1)
        except (ImportError, OSError):
            pass
        atomic_json(self.path, result)
        return result
