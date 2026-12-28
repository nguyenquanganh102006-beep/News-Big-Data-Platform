import os
from pathlib import Path
from tempfile import TemporaryDirectory
import polars as pl

from .base import Engine


class Polars(Engine):
    def initialize(self):
        self.version = pl.__version__
        self._folders = {}
        self._base=Path(os.environ.get("PHASE6_TMP","data_artifacts/phase6/tmp"))
        self._base.mkdir(parents=True,exist_ok=True)

    def _load(self,snap,frames):
        self._folders[snap.key]=TemporaryDirectory(dir=self._base)
        for name,frame in frames.items():
            frame.write_parquet(self._path(snap,name),compression="zstd",statistics=True)

    def _path(self,snap,name):
        return Path(self._folders[snap.key].name)/(name+".parquet")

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
            return {"snapshot_bytes":sum(self._path(snap,n).stat().st_size for n in snap.schemas)}

    def _remove(self,snap):
        folder=self._folders.pop(snap.key,None)
        if folder:
            folder.cleanup()
