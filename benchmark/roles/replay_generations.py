"""P6 single-writer checkpoints. Watermarks count consumed records, including stale captures."""
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import shutil
import time
from uuid import uuid4

from a2.config import atomic_json
from a2.state import State
from experiment import digest


@dataclass(frozen=True)
class Delivery:
    offset: int
    value: bytes
    topic: str = "p6"
    partition: int = 0


def validate_log(records):
    chain = [sha256(b"").hexdigest()]
    for i, item in enumerate(records):
        if (item.offset, item.topic, item.partition) != (i, "p6", 0):
            raise ValueError("Expected contiguous P6 input from offset zero")
        chain.append(sha256(bytes.fromhex(chain[-1]) + sha256(item.value).digest()).hexdigest())
    return chain


def ingest(state, records, start, end, chunk):
    if not 0 <= start <= end <= len(records) or chunk <= 0:
        raise ValueError("Invalid replay range")
    for index in range(start, end, chunk):
        stats = state.ingest(records[index:min(index+chunk, end)])
        if stats["quarantined"] or stats["replayed"]:
            raise ValueError("Unexpected duplicate offset or quarantine")
    if state.counts()["messages"] != end:
        raise ValueError("Journal did not reach watermark")


class Generations:
    """Sealed snapshots and atomic pointer. Each instance owns one closed log."""
    def __init__(self, root, records, strategy):
        if strategy not in ("batch", "lambda", "kappa"):
            raise ValueError("Unknown strategy")
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.records = tuple(records)
        self.chain = validate_log(self.records)
        self.strategy = strategy
        self.pointer = self.root / "current.json"

    def check(self, generation):
        directory = (self.root / generation["id"]).resolve()
        if directory.parent != self.root.resolve() or generation["strategy"] != self.strategy:
            raise ValueError("Cross-trial publication")
        end = generation["end"]
        if not 0 < end < len(self.chain) or generation["log_sha256"] != self.chain[end]:
            raise ValueError("Input history changed")
        for name, checksum in generation["files"].items():
            path = (directory/name).resolve()
            if not path.is_relative_to(directory) or digest(path) != checksum:
                raise ValueError("Generation file mismatch")
        return directory

    def current(self):
        if not self.pointer.exists():
            return None
        value = json.loads(self.pointer.read_bytes())
        self.check(value)
        return value

    def prefix(self, end, project=None, version=None):
        if self.strategy != "lambda" or not 0 < end < len(self.chain):
            raise ValueError("Invalid Lambda cutoff")
        directory = self.root / uuid4().hex
        directory.mkdir()
        path = directory / "journal.duckdb"
        with closing(State(path)) as state:
            ingest(state, self.records, 0, end, 512)
            frame = state.frame() if project else None
        answer = project(frame, directory, version) if project else None
        return dict(id=directory.name, strategy=self.strategy, end=end, log_sha256=self.chain[end],
                    files={p.relative_to(directory).as_posix(): digest(p)
                           for p in directory.rglob("*") if p.is_file()},
                    kind="master", answer=answer, version=version)

    def stage(self, end, version, project, master=None):
        previous = self.current()
        if not 0 < end < len(self.chain) or (previous and previous["end"] > end):
            raise ValueError("Invalid serving watermark")
        start = time.perf_counter()
        base = None
        if self.strategy == "lambda":
            if not master or master["kind"] != "master" or master["end"] > end:
                raise ValueError("Invalid Lambda master")
            base = master
        elif master is not None:
            raise ValueError("Unexpected batch path")
        elif self.strategy == "kappa" and previous and previous["version"] == version:
            base = previous
        directory = self.root / uuid4().hex
        directory.mkdir()
        journal = directory / "journal.duckdb"
        cutoff = 0
        if base:
            shutil.copyfile(self.check(base) / journal.name, journal)
            cutoff = base["end"]
        with closing(State(journal)) as state:
            ingest(state, self.records, cutoff, end, 512 if self.strategy == "batch" else 128)
            stats = state.counts()
            revision = state.meta("revision")
            frame = state.frame()
        journal_s = time.perf_counter()-start
        answer = project(frame, directory, version)
        files = {str(p.relative_to(directory).as_posix()): digest(p)
                 for p in directory.rglob("*") if p.is_file()}
        return dict(id=directory.name, parent=previous["id"] if previous else None, kind="serving",
                    strategy=self.strategy, end=end, log_sha256=self.chain[end], version=version,
                    cutoff=cutoff, revision=revision, counts=stats, answer=answer, files=files,
                    journal_s=journal_s, stage_s=time.perf_counter()-start)

    def publish(self, staged):
        self.check(staged)
        previous = self.current()
        if staged["kind"] != "serving" or staged["parent"] != (previous["id"] if previous else None):
            raise ValueError("Outdated publication")
        if previous and previous["end"] > staged["end"]:
            raise ValueError("Watermark regression")
        atomic_json(self.pointer, staged)
        return self.current()
