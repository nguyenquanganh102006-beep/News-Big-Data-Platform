"""Six persistent CPU workers exclusive to the single-writer sim124 process."""

from concurrent.futures import ProcessPoolExecutor
from contextlib import contextmanager
import multiprocessing
import os
from time import monotonic

WORKERS = 6


def _piece(task):
    from news_platform.common.processing import classify_rows, extract_rows

    kind, part, cached, annotations = task
    if kind == "classify":
        return classify_rows(part, None, annotations, False, cached)
    return extract_rows(part, False, cached)


def _split(kind, frame, cached, annotations):
    for i in range(WORKERS):
        start = i * frame.height // WORKERS
        end = (i + 1) * frame.height // WORKERS
        if start < end:
            part = frame.slice(start, end - start)
            keys = set(part["article_key"].to_list())
            yield (
                kind,
                part,
                {k: cached[k] for k in keys if k in cached},
                {k: annotations[k] for k in keys if k in annotations},
            )


class SimPool:
    def __init__(self):
        method = "spawn"
        if "forkserver" in multiprocessing.get_all_start_methods():
            method = "forkserver"
            multiprocessing.set_forkserver_preload(["scripts.simulation.sim_preload"])
        self.pool = ProcessPoolExecutor(
            max_workers=WORKERS, mp_context=multiprocessing.get_context(method)
        )

    def process(self, kind, frame, cached, annotations):
        import polars as pl

        started = monotonic()
        parts = self.pool.map(_piece, _split(kind, frame, cached, annotations))
        if kind == "classify":
            # Individual slices may infer Null for optional fields.
            result = pl.DataFrame(
                [r for part in parts for r in part.iter_rows(named=True)], infer_schema_length=None
            )
        else:
            result = pl.concat(list(parts), how="vertical_relaxed")
        if not result["article_key"].equals(frame["article_key"]):
            raise RuntimeError("Worker output changed article order")
        print(
            f"sim124 {kind} rows={frame.height} workers={WORKERS} seconds={monotonic() - started:.3f}",
            flush=True,
        )
        return result

    def classify(self, frame, directory, annotations, enrich, cached):
        if enrich:
            raise ValueError("Sim124 must run offline")
        return self.process("classify", frame, cached, annotations)

    def extract(self, frame, enrich, cached):
        if enrich:
            raise ValueError("Sim124 must run offline")
        return self.process("extract", frame, cached, {})


@contextmanager
def simulation_workers():
    # Only sim_run enters this scope. Each spawned child imports unmodified A2.
    import news_platform.common.processing as processing

    if (
        os.getenv("PHASE7_MONGO_DB") != "phase7_sim124"
        or os.getenv("PHASE7_HDFS_ROOT") != "/a2_sim124"
    ):
        raise RuntimeError("Refusing parallel simulation outside sim124")
    old = processing.classify_rows, processing.extract_rows
    thread_vars = (
        "POLARS_MAX_THREADS",
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
    )
    saved = {k: os.environ.get(k) for k in thread_vars}
    workers = SimPool()
    try:
        os.environ.update(dict.fromkeys(thread_vars, "1"))
        processing.classify_rows, processing.extract_rows = workers.classify, workers.extract
        yield
    finally:
        processing.classify_rows, processing.extract_rows = old
        workers.pool.shutdown(wait=True, cancel_futures=True)
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
