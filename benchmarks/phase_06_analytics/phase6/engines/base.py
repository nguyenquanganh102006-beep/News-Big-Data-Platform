"""Single writer, revision-pinned readers. No adapter can address production tables."""
from contextlib import contextmanager
from dataclasses import dataclass
import json
from threading import Lock, Condition, local
from phase6.synchronization.changes import ChangeSet
from uuid import uuid4
import polars as pl

from .queries import execute, projections

NAMES=("events","articles","links","reviews","extracted","catalog")


@dataclass
class Snapshot:
    key: str
    watermark: str
    schemas: dict
    revision: int = 0


class Engine:
    direct = False
    concurrent_writes = False
    version = "uninitialized"

    def __init__(self):
        self._writer = Lock()
        self._lock = Condition()
        self._blocked = self._invalid = False
        self.last_write = {}
        self._thread = local()
        self._current = None
        self._active = {}

    def prepare_dataset(self, frames, watermark):
        if self.direct and self._current:
            if str(watermark) != self._current.watermark:
                raise ValueError("Direct Gold already provisioned with a different watermark")
            return self._current.key
        return self.refresh(frames, watermark)

    def refresh(self, frames, watermark):
        if set(frames)!=set(NAMES):
            raise ValueError("A complete six-table generation is required")
        with self._writer:
            if self.direct and self._current:
                raise ValueError("Direct engine has no analytics mirror to rebuild")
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
                self._invalid = False
                if prior:
                    snap.revision = prior.revision
                reclaim = prior and prior.key not in self._active
            if reclaim:
                self._remove(prior)
            return snap.key

    def apply_updates(self, delta, watermark=None):
        """Publish only committed ChangeSets. Frame input is for offline fixtures."""
        if not self.concurrent_writes and getattr(self._thread,"active",None):
            raise RuntimeError("Cannot upgrade active reader to writer")
        with self._writer:
            prior = self._current
            if not prior or self._invalid:
                raise RuntimeError("No valid generation")
            if not isinstance(delta, ChangeSet):
                before = {k:self.read_table(k) for k in NAMES}
                delta = ChangeSet.between(before,delta,prior.revision+1,"fixture").project(delta)
            if watermark is not None and delta.commit and delta.commit != watermark:
                raise ValueError("Commit mismatch")
            if delta.revision <= prior.revision:
                if delta.revision == prior.revision and delta.commit != prior.watermark:
                    raise ValueError("Conflicting revision")
                return prior.key
            if delta.revision != prior.revision + 1:
                raise ValueError("Revision gap")
            if not self.direct and not (watermark or delta.commit):
                raise ValueError("Missing commit")
            snap = Snapshot(prior.key, str(watermark or delta.commit), prior.schemas, revision=delta.revision)
            with self._lock:
                self._blocked = True
                try:
                    if not self.concurrent_writes:
                        self._lock.wait_for(lambda: prior.key not in self._active)
                    self.last_write = self._apply(snap,delta) if self.direct or delta.upserts or delta.deletes else {}
                    if not snap.watermark:
                        from phase6.synchronization.source import now
                        snap.watermark = now()
                    self._current = snap
                except Exception:
                    # Standalone document/column stores may have accepted a partial batch.
                    # Expose no further reads until the isolated repetition is reset.
                    self._invalid = True
                    raise
                finally:
                    self._blocked = False
                    self._lock.notify_all()
                reclaim = prior.key not in self._active and snap.key != prior.key
            if reclaim:
                self._remove(prior)
            return snap.key

    def _begin_read(self, snap):
        pass

    def _end_read(self):
        pass

    @contextmanager
    def pin(self):
        if getattr(self._thread,"active",None) is not None:
            yield self._thread.active
            return
        with self._lock:
            self._lock.wait_for(lambda: not self._blocked)
            snap = self._current
            if not snap or self._invalid:
                raise RuntimeError("No visible snapshot")
            self._begin_read(snap)
            self._active[snap.key] = self._active.get(snap.key,0) + 1
        self._thread.active = snap
        try:
            yield snap
        finally:
            del self._thread.active
            try:
                self._end_read()
            finally:
                with self._lock:
                    self._active[snap.key] -= 1
                    if not self._active[snap.key]:
                        del self._active[snap.key]
                    self._lock.notify_all()
                    reclaim = snap.key != self._current.key and snap.key not in self._active
            if reclaim:
                self._remove(snap)

    def get_watermark(self):
        with self.pin() as snap:
            return snap.watermark

    def execute_query(self,qid,params=None):
        with self.pin() as snap:
            if qid.startswith("Q") or qid == "AQ6.H2":
                from .performance import query
                return query(self,snap,qid,params or {})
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
                if self._active:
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
