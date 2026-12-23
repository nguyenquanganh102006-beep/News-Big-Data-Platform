"""Bounded W3+W1 replay drivers for the isolated P6 serving experiment."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from queue import SimpleQueue
import shutil
from time import perf_counter

from a2.bulk_state import BulkState
from replay_generations import Delivery


def journal(path):
    state = BulkState(path)
    state.db.execute("SET memory_limit='512MB'")
    return closing(state)


def append(state, rows, start):
    if not rows or any((r.topic, r.partition, r.offset) != ("p6", 0, start+i)
                       for i,r in enumerate(rows)):
        raise ValueError("Non-contiguous input")
    stats = state.ingest(rows)
    if stats["received"] != len(rows) or stats["replayed"]:
        raise ValueError("Journal did not accept the complete block")
    return start+len(rows)


def tail(traffic, size):
    offset = traffic.boundary
    while offset < traffic.end:
        # Wait until the whole microbatch is available, including the short final one.
        end = min(offset+size, traffic.end)
        if not traffic.read(end-1, limit=1):
            raise ValueError("Live input stopped early")
        block = traffic.read(offset, limit=end-offset)
        if len(block) != end-offset:
            raise ValueError("Truncated live prefix")
        yield block
        offset = end


def speed_branch(traffic, path, size, ready):
    """Materialize live changes independently. Keep envelopes for cross-branch conflict resolution."""
    start = perf_counter()
    offset = traffic.boundary
    cuts = []
    with journal(path) as state:
        state.db.execute("CREATE TABLE changes(pos BIGINT PRIMARY KEY, envelope BLOB)")
        for block in tail(traffic, size):
            offset = append(state, block, offset)
            state.db.execute("BEGIN")
            try:
                state.db.executemany("INSERT INTO changes VALUES (?,?)", [(r.offset,r.value) for r in block])
                state.db.execute("COMMIT")
            except BaseException:
                state.db.execute("ROLLBACK")
                raise
            cuts.append(dict(end=offset, committed_s=perf_counter(), revision=state.meta("revision")))
            ready.put(changes(state.db, block[0].offset, offset))
        counts = state.counts()
    return dict(start_s=start, finish_s=perf_counter(), cuts=cuts, counts=counts)


def changes(db, start, end):
    rows = db.execute("""SELECT pos,envelope,message_fingerprint FROM changes
        JOIN kafka_messages ON offset_id=pos WHERE pos>=? AND pos<? ORDER BY pos""",
        [start,end]).fetchall()
    if len(rows) != end-start or any(i != start+j or sha256(raw).hexdigest() != digest
                                     for j,(i,raw,digest) in enumerate(rows)):
        raise ValueError("Speed ledger differs from raw input")
    return [Delivery(i,raw) for i,raw,_ in rows]


def execute(root, traffic, strategy, publish, size=512):
    """publish(path, exclusive_end) is called only with a closed DuckDB journal."""
    root = Path(root)
    root.mkdir(exist_ok=False, parents=True)
    if strategy not in ("batch","lambda","kappa") or size < 1:
        raise ValueError("Unknown strategy or invalid block size")
    path = root/"serving.duckdb"
    offset = 0
    details = dict(strategy=strategy, cuts=[])

    def emit(end, source):
        publish(source, end)
        details["cuts"].append(end)

    if strategy == "batch":
        with journal(path) as state:
            for _, rows in traffic.ordered_blocks():
                offset = append(state, rows, offset)
        emit(offset, path)
    elif strategy == "kappa":
        # One reducer for both the initial replay and all subsequent live cuts.
        # No secondary batch matcher. A checkpoint is closed before each projection.
        def stream():
            yield from traffic.history()
            yield None
            for block in tail(traffic, size):
                yield block
                yield None

        blocks = iter(stream())
        while offset < traffic.end:
            with journal(path) as state:
                for rows in blocks:
                    if rows is None:
                        break
                    offset = append(state, rows, offset)
                else:
                    raise ValueError("Missing replay records")
            emit(offset, path)
    else:
        master = root/"master.duckdb"
        speed = root/"speed.duckdb"
        with ThreadPoolExecutor(max_workers=1) as pool:
            ready = SimpleQueue()
            future = pool.submit(speed_branch, traffic, speed, size, ready)
            future.add_done_callback(lambda _:ready.put(None))
            with journal(master) as state:
                for block in traffic.history():
                    offset = append(state, block, offset)
            if offset != traffic.boundary:
                raise ValueError("Incorrect master cutoff")
            emit(offset, master)
            # Replay each committed prefix against a private copy without waiting
            # for the rest of W1. Keep the master immutable for future rebuilds.
            shutil.copyfile(master, path)
            while (rows := ready.get()) is not None:
                with journal(path) as state:
                    offset = append(state, rows, offset)
                emit(offset, path)
            details["speed"] = future.result()
    if offset != traffic.end:
        raise ValueError("Incomplete replay")
    return path, details
