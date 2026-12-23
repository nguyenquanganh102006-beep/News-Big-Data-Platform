"""W6. Read a complete dashboard pack against one immutable generation per request."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import sha256
import json
from pathlib import Path
from threading import Barrier, BrokenBarrierError
from time import perf_counter

import duckdb
from a2.config import atomic_json
from broker_timing import quantiles
from dashboard_queries import execute, workload
from query_pack import logical_result
from serving_snapshot import canonical


def signature(answer):
    return sha256(canonical(answer).encode("utf8")).hexdigest()


def reference(paths):
    answers = []
    for index, path in enumerate(paths):
        with duckdb.connect(str(path), read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            if not index:
                key = db.execute("""SELECT event_id FROM event_articles GROUP BY event_id
                    ORDER BY count(DISTINCT article_key) DESC, event_id LIMIT 1""").fetchone()[0]
                queries = workload(key)
            answers.append(execute(db, queries))
    if len(answers) != 2 or answers[0]["overview"] == answers[1]["overview"] or len(queries) != 14:
        raise ValueError("Expected two distinct W6 generations")
    return queries, answers


def duck_reader(stack, paths):
    connections = []
    for path in paths:
        db = stack.enter_context(duckdb.connect(str(path), read_only=True))
        db.execute("SET TimeZone='UTC'")
        db.execute("SET threads=1")
        connections.append(db)
    def query(generation, sql, params):
        return logical_result(connections[generation].execute(sql, params).fetchall())
    return query


def presto_reader(stack, schemas):
    from presto_queries import Presto, render
    client = Presto(schemas[0])
    stack.callback(client.close)
    def query(generation, sql, params):
        client.client.headers["X-Presto-Schema"] = schemas[generation]
        return client.query(render(sql, params), timeout=300)
    return query


def spark_reader(stack, sessions):
    from spark_query_probe import spark_sql, normalize
    def query(generation, sql, params):
        return normalize(sessions[generation].sql(spark_sql(sql), args=params or None).collect())
    return query


def summary(samples, clients, queries):
    result = {}
    for phase, generation in (("first", 0), ("warm", 0), ("overlap", 0), ("after", 1), ("rollback", 0)):
        group = [row for row in samples if row["phase"] == phase]
        if sorted(row["client"] for row in group) != list(range(clients)):
            raise ValueError("Incomplete client coverage")
        if any(row["generation"] != generation or set(row["seconds"]) != set(queries) for row in group):
            raise ValueError("Unexpected generation or query set")
        duration = max(row["end"] for row in group) - min(row["start"] for row in group)
        result[phase] = dict(pack_s=quantiles(row["end"]-row["start"] for row in group),
                             query_s={name: quantiles(row["seconds"][name] for row in group)
                                      for name in queries}, wall_s=duration, packs_per_s=clients/duration)
    return result


def measure(pointer, clients, queries, expected, reader):
    """Publish a prebuilt generation during one in-flight read per client.

    The rendezvous is outside each SQL timer. Pack latency during overlap
    includes the wait for the slowest first query and publication.
    """
    if clients not in (1, 5, 10):
        raise ValueError("Unexpected client count")
    pointer = Path(pointer)
    if pointer.exists():
        raise FileExistsError(pointer)
    origin = perf_counter()
    atomic_json(pointer, {"generation": 0})
    barrier = Barrier(clients + 1, timeout=600)
    fingerprints = list(map(signature, expected))
    def read(index):
        samples = []
        try:
            with ExitStack() as stack:
                query = reader(stack)
                for phase in ("first", "warm", "overlap", "after", "rollback"):
                    barrier.wait()
                    start = perf_counter()
                    generation = json.loads(pointer.read_bytes())["generation"]
                    answer, seconds = {}, {}
                    for position, (name, (sql, params)) in enumerate(queries.items()):
                        tick = perf_counter()
                        answer[name] = query(generation, sql, params)
                        seconds[name] = perf_counter()-tick
                        if phase == "overlap" and position == 0:
                            barrier.wait()
                            barrier.wait()
                    end = perf_counter()
                    checksum = signature(answer)
                    if checksum != fingerprints[generation]:
                        raise ValueError(f"Inconsistent dashboard result in {phase} client {index}")
                    samples.append(dict(client=index, generation=generation, phase=phase,
                                        start=start-origin, end=end-origin, seconds=seconds, sha256=checksum))
                    barrier.wait()
            return samples
        except BaseException:
            barrier.abort()
            raise

    changes = []
    with ThreadPoolExecutor(max_workers=clients) as pool:
        readers = [pool.submit(read, index) for index in range(clients)]
        try:
            for phase in ("first", "warm", "overlap", "after", "rollback"):
                if phase == "rollback":
                    started = perf_counter()
                    atomic_json(pointer, {"generation": 0})
                    changes.append(dict(generation=0, start=started-origin, end=perf_counter()-origin))
                barrier.wait()
                if phase == "overlap":
                    barrier.wait()
                    started = perf_counter()
                    atomic_json(pointer, {"generation": 1})
                    changes.append(dict(generation=1, start=started-origin, end=perf_counter()-origin))
                    barrier.wait()
                barrier.wait()
        except BaseException:
            barrier.abort()
            for job in readers:
                error = job.exception()
                if error and not isinstance(error, BrokenBarrierError):
                    raise error
            raise
        samples = [sample for job in readers for sample in job.result()]
    for row in samples:
        if row["phase"] == "overlap" and not row["start"] <= changes[0]["start"] <= changes[0]["end"] <= row["end"]:
            raise ValueError("Missing publication overlap")
    return dict(clients=clients, changes=changes, samples=samples, expected_sha256=fingerprints,
                phases=summary(samples, clients, queries), query_sha256=signature(queries))
