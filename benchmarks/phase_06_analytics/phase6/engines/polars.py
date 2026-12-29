"""Immutable per-revision file sets, hard-linked unchanged buckets."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
import polars as pl

from .base import Engine
from phase6.synchronization.changes import key


class Polars(Engine):
    concurrent_writes = True

    def initialize(self):
        self.version = pl.__version__
        self._folders = {}
        self._counts = {}
        self._base = Path(os.environ.get("PHASE6_TMP","data_artifacts/phase6/tmp"))
        self._base.mkdir(parents=True, exist_ok=True)

    def _new(self, snap):
        self._folders[snap.key] = TemporaryDirectory(dir=self._base)
        return Path(self._folders[snap.key].name)

    def _parts(self, name, frame, n):
        return {idx[0]:data for idx,data in frame.with_columns(
            (pl.col(key(name)).hash(seed=6) % n).alias("_bucket")
        ).partition_by("_bucket", as_dict=True, include_key=False).items()}

    def _write(self, path, frame):
        frame.write_parquet(path, compression="zstd", statistics=True, row_group_size=65536)
        return path.stat().st_size

    def _load(self, snap, frames):
        root = self._new(snap)
        self._counts[snap.key] = {}
        for name,frame in frames.items():
            n = max(4, (frame.height + 32767)//32768) if name != "extracted" else 1
            self._counts[snap.key][name] = n
            parts = self._parts(name,frame,n)
            for i in range(n):
                self._write(root/f"{name}-{i}.parquet",parts.get(i,frame.head(0)))

    def _apply(self, snap, delta):
        prior = self._current
        snap.key = "p6_"+uuid4().hex
        root = self._new(snap)
        self._counts[snap.key] = self._counts[prior.key]
        written = touched = 0
        try:
            for name,n in self._counts[snap.key].items():
                pk = key(name)
                inserts = self._parts(name,delta.upserts[name],n) if name in delta.upserts else {}
                remove = self._parts(name,pl.DataFrame({pk:delta.deletes[name]}),n) if name in delta.deletes else {}
                for i in range(n):
                    target = root/f"{name}-{i}.parquet"
                    old = Path(self._folders[prior.key].name)/target.name
                    if i not in inserts and i not in remove:
                        target.hardlink_to(old)
                        continue
                    existing = pl.read_parquet(old)
                    added = inserts.get(i,existing.head(0))
                    ids = list(added[pk]) + (list(remove[i][pk]) if i in remove else [])
                    written += self._write(target,existing.filter(~pl.col(pk).is_in(ids)).vstack(added))
                    touched += 1
            return dict(partitions_written=touched, parquet_bytes=written)
        except Exception:
            self._remove(snap)
            raise

    def _path(self,snap,name):
        return sorted(Path(self._folders[snap.key].name).glob(name+"-*.parquet"))

    def _read(self,snap,name):
        return pl.read_parquet(self._path(snap,name),columns=list(snap.schemas[name]))

    def _group(self,snap,name,keys,predicate):
        data=pl.scan_parquet(self._path(snap,name))
        if predicate:
            col,word=predicate
            data=data.filter(pl.col(col).str.contains(word,literal=True))
        plan=data.group_by(keys).agg(pl.len()) if keys else data.select(pl.len())
        self._thread.last=plan
        return plan.collect().rows()

    def explain(self,qid=None):
        return self._thread.last.explain(optimized=True)

    def measure_resources(self):
        with self.pin() as snap:
            files = [p for n in snap.schemas for p in self._path(snap,n)]
            size = sum(p.stat().st_size for p in files)
            return dict(snapshot_bytes=size,storage_bytes=size,files=len(files))

    def _remove(self,snap):
        folder=self._folders.pop(snap.key,None)
        self._counts.pop(snap.key,None)
        if folder:
            folder.cleanup()
