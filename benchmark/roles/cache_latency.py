"""P5 W6. Compare the same immutable DuckDB query packs with and without a cache."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from collections import Counter
from pathlib import Path
from threading import Barrier
from time import perf_counter, process_time
from uuid import uuid4
import hashlib
import tempfile
import math
import shutil
import socket
import sys

import duckdb

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "src"), str(Path(__file__).parent)]
from experiment import digest
from query_pack import QUERIES, logical_result, prepare, results
from query_cache import Memcached, RedisCache, cached
from serving_snapshot import canonical


class PersistentMemcached(Memcached):
    """One socket per reader. Reuse the bounded request/response parser."""
    def __init__(self):
        super().__init__()
        self.connection = super()._connect()
        self.connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

    def _connect(self):
        return nullcontext(self.connection)


def next_generation(original, destination):
    shutil.copyfile(original, destination)
    with duckdb.connect(str(destination)) as db:
        db.execute("BEGIN")
        db.execute("""INSERT INTO events SELECT '__p5_event__',first_published_at,NULL,NULL,country,
                   region,city,province,district,recorded_day,recorded_month
                   FROM events ORDER BY event_id LIMIT 1""")
        db.execute("""INSERT INTO articles VALUES('__p5_article__','__p5_source__','Cache control',
                   TIMESTAMPTZ '2026-12-18 00:00:00+00')""")
        db.execute("INSERT INTO event_articles(article_key,event_id) VALUES('__p5_article__','__p5_event__')")
        db.execute("UPDATE generation SET value=1")
        db.execute("COMMIT")
        db.execute("CHECKPOINT")


def distribution(values):
    ordered = sorted(values)
    return {"n": len(ordered), **{f"p{p}": ordered[math.ceil(p * len(ordered) / 100) - 1]
                                 for p in (50, 95, 99)}}


def summarize(records, clients, phases, backend):
    metrics = {}
    for phase, _, rounds in phases:
        rows = [r for r in records if r["phase"] == phase]
        if len(rows) != clients * rounds:
            raise ValueError("Missing query packs")
        counts = Counter(value for row in rows for value in row["outcomes"])
        n = len(rows) * len(QUERIES)
        if backend == "none":
            valid = counts == {"direct": n}
        elif phase.startswith("warm"):
            valid = counts == {"hit": n}
        elif phase == "forced_miss":
            valid = counts == {"miss": n}
        else:
            valid = counts["miss"] >= len(QUERIES) and counts["miss"] + counts["hit"] == n
        if not valid:
            raise ValueError(f"Unexpected cache behavior in {phase}: {counts}")
        metrics[phase] = dict(outcomes=dict(counts), pack_ms=distribution(r["pack_ms"] for r in rows),
                              query_ms={k: distribution(r["ms"][k] for r in rows) for k in QUERIES},
                              elapsed_s=max(r["end"] for r in rows) - min(r["start"] for r in rows))
    return metrics


def measure(paths, backend, clients, warm=25, misses=10):
    if backend not in ("redis", "memcached", "none") or clients < 1 or min(warm, misses) < 1:
        raise ValueError("Invalid cache trial parameters")
    started = perf_counter()
    generations = [digest(path) for path in paths]
    expected = []
    for path in paths:
        with duckdb.connect(str(path), read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            expected.append(results(db))
    if expected[0]["overview"] == expected[1]["overview"]:
        raise ValueError("Missing generation update")
    phases = [("cold", 0, 1), ("warm_before", 0, warm), ("invalidate", 1, 1),
              ("warm_after", 1, warm), ("forced_miss", 1, misses)]
    namespace = "role:p5:" + uuid4().hex
    barrier = Barrier(clients, timeout=120)
    prepared = perf_counter()

    def reader(index):
        records = []
        try:
            with ExitStack() as stack:
                dbs = [stack.enter_context(duckdb.connect(str(path), read_only=True)) for path in paths]
                for db in dbs:
                    db.execute("SET TimeZone='UTC'")
                    db.execute("SET threads=1")
                client = None
                if backend == "memcached":
                    client = PersistentMemcached()
                    stack.callback(client.connection.close)
                elif backend == "redis":
                    client = RedisCache()
                    stack.callback(client.client.close)
                if client and client.version() != {"memcached": "1.6.33", "redis": "7.4.2"}[backend]:
                    raise ValueError("Unexpected server version")
                ready = perf_counter() - prepared
                for phase, generation, rounds in phases:
                    db = dbs[generation]
                    barrier.wait()
                    for i in range(rounds):
                        ns = "role:p5:" + uuid4().hex if phase == "forced_miss" else namespace
                        answer, timings, outcomes = {}, {}, []
                        begin = perf_counter()
                        for name, sql in QUERIES.items():
                            tick = perf_counter()
                            def compute(sql=sql):
                                return logical_result(db.execute(sql).fetchall())
                            if client is None:
                                value, outcome = compute(), "direct"
                            else:
                                value, outcome = cached(client, ns, generations[generation],
                                                        {"sql": sql, "version": 1}, compute, ttl=600)
                            timings[name] = 1000 * (perf_counter() - tick)
                            answer[name] = value
                            outcomes.append(outcome)
                        end = perf_counter()
                        if answer != expected[generation]:
                            raise ValueError(f"Stale or incorrect answer {phase} reader {index} pack {i}")
                        records.append(dict(reader=index, phase=phase, start=begin-started, end=end-started,
                                            pack_ms=(end-begin)*1000, ms=timings, outcomes=outcomes))
                return ready, records
        except BaseException:
            barrier.abort()
            raise

    cpu = process_time()
    with ThreadPoolExecutor(max_workers=clients) as pool:
        groups = list(pool.map(reader, range(clients)))
    cpu_seconds = process_time() - cpu
    records = [row for _, rows in groups for row in rows]
    if generations != [digest(path) for path in paths]:
        raise ValueError("Generation changed")
    return dict(metrics=summarize(records, clients, phases, backend), packs=len(records),
                worker_cpu_s=cpu_seconds, setup_s=prepared-started, reader_setup_s=max(g[0] for g in groups),
                generation_sha256=generations, query_order=list(QUERIES),
                answers_sha256=hashlib.sha256(canonical(expected).encode()).hexdigest()), records


def trial(database, target, backend, clients, repetition):
    from a2.config import atomic_json
    from experiment import core_fingerprint
    groups = Path("/sys/fs/cgroup")
    quota, period = map(int, (groups / "cpu.max").read_text().split())
    memory = int((groups / "memory.max").read_text())
    if (quota / period, memory) != ((2, 5 * 1024**3) if backend == "none" else (1, 4 * 1024**3)):
        raise RuntimeError("Unexpected worker limits")
    source = digest(database)
    core = core_fingerprint()
    target.mkdir(exist_ok=False)
    with tempfile.TemporaryDirectory(dir="/work", prefix="cache-latency-") as scratch:
        paths = [Path(scratch) / f"generation_{n}.duckdb" for n in range(2)]
        start = perf_counter()
        materialization = prepare(database, paths[0])
        next_generation(*paths)
        setup = perf_counter() - start
        report, samples = measure(paths, backend, clients)
        report.update(materialization=materialization, materialize_and_update_s=setup,
                      peak_worker_bytes=int((groups / "memory.peak").read_text()),
                      worker_limits=[quota / period, memory], duckdb_version=duckdb.__version__)
    if digest(database) != source or core_fingerprint() != core:
        raise ValueError("Source changed during cache trial")
    atomic_json(target / "samples.json", samples)
    report.update(status="passed", core_sha256=core, source_database_sha256=source,
                  samples_sha256=digest(target / "samples.json"), backend=backend,
                  clients=clients, repetition=repetition, script_sha256=digest(Path(__file__)))
    atomic_json(target / "trial.json", report)


if __name__ == "__main__":
    trial(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], int(sys.argv[4]), int(sys.argv[5]))
