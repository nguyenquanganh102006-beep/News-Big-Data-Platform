"""Opt-in structured timing. No article bodies, credentials or identifiers."""

from contextlib import contextmanager
import json
import os
import time

ENABLED = os.getenv("PHASE77_PROFILE") == "1"


@contextmanager
def stage(name):
    metrics = {}
    if not ENABLED:
        yield metrics
        return
    start, cpu = time.perf_counter_ns(), time.thread_time_ns()
    try:
        yield metrics
    except BaseException:
        metrics["failed"] = 1
        raise
    finally:
        metrics.update(
            stage=name,
            wall_ms=(time.perf_counter_ns() - start) / 1e6,
            cpu_ms=(time.thread_time_ns() - cpu) / 1e6,
            end_ms=time.time_ns() // 1000000,
        )
        try:
            record = "P77 " + json.dumps(metrics, separators=(",", ":")) + "\n"
            os.write(2, record.encode())
        except (TypeError, ValueError, OSError):
            pass
