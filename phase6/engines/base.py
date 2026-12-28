"""Single-writer, immutable snapshot generations. No adapter can address production tables."""
from contextlib import contextmanager
from dataclasses import dataclass
import json
from threading import Lock, local
from uuid import uuid4
import polars as pl

from .queries import execute, projections

NAMES=("events","articles","links","reviews","extracted","catalog")


@dataclass
class Snapshot:
    key: str
    watermark: str
    schemas: dict
    readers: int = 0


class Engine:
    version = "uninitialized"

    def __init__(self):
        self._writer = Lock()
        self._lock = Lock()
        self._thread = local()
        self._current = None

    def prepare_dataset(self, frames, watermark):
        return self.refresh(frames, watermark)

    def refresh(self, frames, watermark):
        if set(frames)!=set(NAMES):
            raise ValueError("A complete six-table generation is required")
        with self._writer:
            snap = Snapshot("p6_"+uuid4().hex, str(watermark), {k:f.schema for k,f in frames.items()})
            enriched = projections(frames)
            try:
                self._load(snap,enriched)
                for name in NAMES:
                    if self._group(snap,name,[],None)!=[(len(frames[name]),)]:
                        raise ValueError(f"Incomplete refresh: {name}")
            except Exception:
                self._remove(snap)
                raise
            with self._lock:
                prior, self._current = self._current, snap
                reclaim = prior and not prior.readers
            if reclaim:
                self._remove(prior)
            return snap.key

    def apply_updates(self, frames, watermark):
        """Input is the complete post-update image. Charge the entire replacement."""
        return self.refresh(frames,watermark)

    @contextmanager
    def pin(self):
        if getattr(self._thread,"active",None) is not None:
            yield self._thread.active
            return
        with self._lock:
            snap = self._current
            if not snap:
                raise RuntimeError("No visible snapshot")
            snap.readers += 1
        self._thread.active = snap
        try:
            yield snap
        finally:
            del self._thread.active
            with self._lock:
                snap.readers -= 1
                reclaim = snap is not self._current and snap.readers == 0
            if reclaim:
                self._remove(snap)

    def get_watermark(self):
        with self.pin() as snap:
            return snap.watermark

    def execute_query(self,qid,params=None):
        with self.pin() as snap:
            def group(name,keys,predicate=None):
                return self._group(snap,name,keys,predicate)
            return execute(group,qid,params or {})

    def read_table(self,name):
        if name not in NAMES:
            raise ValueError(name)
        with self.pin() as snap:
            frame = self._read(snap,name)
            return frame.select(list(snap.schemas[name])).cast(snap.schemas[name])

    def measure_resources(self):
        return {}

    def validate_results(self,expected,actual,ordered=False):
        from phase6.validation import compare
        return compare(expected,actual,ordered=ordered)

    def cleanup(self):
        with self._writer:
            with self._lock:
                current = self._current
                if current and current.readers:
                    raise RuntimeError("Close readers before cleanup")
                self._current = None
            if current:
                self._remove(current)
            self._close()

    def _close(self):
        pass


def portable(frame):
    """Preserve microseconds in BSON/Trino/CH. Do not round civil dates."""
    exprs=[]
    for key,dtype in frame.schema.items():
        if isinstance(dtype,pl.Datetime):
            exprs.append(pl.col(key).cast(pl.Int64))
        if isinstance(dtype,pl.List):
            exprs.append(pl.col(key).map_elements(lambda x:json.dumps(x.to_list(),ensure_ascii=False),
                                                  return_dtype=pl.String))
    return frame.with_columns(exprs)


def restore(rows,schema):
    columns={key:pl.Int64 if isinstance(dtype,pl.Datetime) else
             pl.String if isinstance(dtype,pl.List) else dtype for key,dtype in schema.items()}
    frame=pl.DataFrame(rows,schema=columns,orient="row")
    return frame.with_columns(pl.col(k).str.json_decode(v) for k,v in schema.items() if isinstance(v,pl.List)).cast(schema)
