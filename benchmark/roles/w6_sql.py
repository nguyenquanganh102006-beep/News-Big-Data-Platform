"""Paired P5 W6 dashboard SQL trials on immutable generations with a concurrent publication."""
from contextlib import closing, ExitStack
import json
import os
from pathlib import Path
import random
import sys
import tempfile
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT/"src"), str(Path(__file__).parent)]
from a2.config import atomic_json
from experiment import digest, core_fingerprint, current, freeze_harness
from checked_trial import load_checked

SEED = 20261220
ORIGIN = "P1-bulk-polars-182129-908b15"
ENGINES = ("duckdb", "spark", "presto")
SCOPE = ("One process per repetition. Three client counts, first read, warm, concurrent pointer "
         "switch, fresh read and rollback. Two materialized generations. No production traffic.")


def rotated(items, repetition, seed):
    values = list(items)
    random.Random(seed).shuffle(values)
    if repetition > 3:
        values.reverse()
    start = (repetition - 1) % 3
    return values[start:] + values[:start]


def order(repetition):
    return rotated([1, 5, 10], repetition, SEED)


def plan(previous, version=1):
    jobs = []
    for rep in range(1, 6):
        engines = rotated(ENGINES, rep, SEED*2)
        for engine in engines:
            remote = engine == "presto"
            args = ["benchmark/roles/w6_sql.py", "@host_experiment" if remote else "@container_experiment",
                    ORIGIN, "host" if remote else "local", engine, str(rep)]
            jobs.append(dict(name=f"w6_{engine}_r{rep}", kind="host" if remote else "worker", args=args,
                output=dict(directory="presto_checks" if remote else "w6_checks",
                            file="presto_validation.json" if remote else "w6_validation.json",
                            expected=dict(candidate=engine, origin_trial=ORIGIN, repetition=rep, packs=80,
                                          queries_equal=True, production_pointer_unchanged=True,
                                          business_source_unchanged=True, fixture_unchanged=True))))
    return dict(id=f"p5_w6_sql_n5_v{version}", seed=SEED, requires_queue=previous+".json",
                scope=SCOPE, jobs=jobs)


def setup_spark(stack, paths, root):
    from pyspark.sql import SparkSession
    from spark_query_probe import export_tables, normalize
    from query_generations import spark_reader, signature
    from serving_snapshot import canonical
    import duckdb
    os.environ["TZ"] = "UTC"
    time.tzset()
    spark = (SparkSession.builder.master("local[2]").appName("p5-w6")
             .config("spark.ui.enabled","false").config("spark.sql.session.timeZone","UTC")
             .config("spark.sql.shuffle.partitions","2")
             .config("spark.sql.warehouse.dir", str(root/"warehouse")).getOrCreate())
    stack.callback(spark.stop)
    assert spark.version == "3.5.6"
    sessions, tables = [], []
    for index, path in enumerate(paths):
        session = spark.newSession()
        work = root / str(index)
        work.mkdir()
        with duckdb.connect(str(path), read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            meta = export_tables(db, work)
            for name, item in meta.items():
                frame = session.read.parquet(str(work/(name+".parquet")))
                frame.createOrReplaceTempView(name)
                expected = sorted(map(canonical, normalize(db.execute("SELECT * FROM "+name).fetchall())))
                observed = sorted(map(canonical, normalize(frame.collect())))
                assert expected == observed, name
                item.update(rows=len(expected), logical_sha256=signature(observed))
            tables.append(meta)
        sessions.append(session)
    return lambda resources: spark_reader(resources, sessions), spark.version, tables


def setup_presto(paths):
    import duckdb
    from presto_probe import ready
    from presto_queries import Presto, stage
    from query_generations import presto_reader
    schemas, tables = [], []
    for path in paths:
        schema = "p5_"+uuid4().hex
        with closing(Presto(schema)) as server, duckdb.connect(str(path), read_only=True) as db:
            version = ready(server)
            db.execute("SET TimeZone='UTC'")
            tables.append(stage(db, server))
        schemas.append(schema)
    return lambda resources: presto_reader(resources, schemas), version, tables


def validate(result):
    from query_generations import summary
    groups = result["groups"]
    assert [g["clients"] for g in groups] == order(result["repetition"])
    assert result["packs"] == sum(len(g["samples"]) for g in groups) == 80
    for g in groups:
        assert [change["generation"] for change in g["changes"]] == [1, 0]
        switch, rollback = g["changes"]
        assert 0 <= switch["start"] <= switch["end"] < rollback["start"] <= rollback["end"]
        assert g["expected_sha256"] == groups[0]["expected_sha256"]
        assert g["query_sha256"] == groups[0]["query_sha256"]
        assert len(g["expected_sha256"]) == 2 and len(set(g["expected_sha256"])) == 2
        names = list(g["samples"][0]["seconds"])
        assert len(names) == 14
        assert g["phases"] == summary(g["samples"], g["clients"], names)
        for item in g["samples"]:
            if item["phase"] == "overlap":
                assert item["start"] <= switch["start"] <= switch["end"] <= item["end"]
            if item["phase"] == "after":
                assert switch["end"] <= item["start"] <= item["end"] <= rollback["start"]
            if item["phase"] == "rollback":
                assert item["start"] >= rollback["end"]
            assert item["sha256"] == g["expected_sha256"][item["generation"]]


def trial(exp, origin, engine, rep, target):
    import duckdb
    from cache_latency import next_generation
    from query_pack import prepare
    from query_generations import reference, measure, duck_reader
    path = exp/"runs"/origin/"canonical.duckdb"
    group = Path("/sys/fs/cgroup")
    quota, period = map(int,(group/"cpu.max").read_text().split())
    limits = [quota/period, int((group/"memory.max").read_text())]
    assert limits == ([1, 2*1024**3] if engine=="presto" else [2, 5*1024**3])
    report = dict(repetition=rep, database_sha256=digest(path), groups=[], worker_limits=limits)
    report["worker_started_unix"] = time.time()
    with tempfile.TemporaryDirectory(dir="/work") as tmp, ExitStack() as stack:
        root = Path(tmp)
        paths = [root/f"v{i}.duckdb" for i in range(2)]
        report["setup"] = prepare(path, paths[0])
        start = time.perf_counter()
        next_generation(*paths)
        report["update_s"] = time.perf_counter()-start
        queries, expected = reference(paths)
        start = time.perf_counter()
        if engine == "spark":
            reader, version, tables = setup_spark(stack, paths, root)
        elif engine == "presto":
            reader, version, tables = setup_presto(paths)
        else:
            reader = lambda resources: duck_reader(resources, paths)
            version, tables = duckdb.__version__, []
        report.update(version=version, tables=tables, engine_setup_s=time.perf_counter()-start)
        report["packs_started_unix"] = time.time()
        for n in order(rep):
            report["groups"].append(measure(root/f"pointer_{n}.json", n, queries, expected, reader))
            atomic_json(target/"partial.json", report)
        report["packs_finished_unix"] = time.time()
    report["packs"] = sum(len(g["samples"]) for g in report["groups"])
    report["peak_worker_bytes"] = int((group/"memory.peak").read_text())
    cpu = dict(line.split() for line in (group/"cpu.stat").read_text().splitlines())
    report["worker_cpu_s"] = int(cpu["usage_usec"])/1e6
    report["worker_io"] = (group/"io.stat").read_text().splitlines()
    assert digest(path) == report["database_sha256"]
    validate(report)
    return report


def run(exp, origin, role, engine, rep):
    assert engine in ENGINES and origin == ORIGIN and 1 <= rep <= 5
    if role == "host":
        from presto_probe import COMPOSE, IMAGE
        from query_service import host
        assert engine == "presto"
        host(exp, origin, engine, engine, SCOPE, COMPOSE, IMAGE, validate,
             script="benchmark/roles/w6_sql.py", extra=(engine, str(rep)))
    elif role == "local":
        assert engine in ("duckdb","spark")
        core = core_fingerprint()
        assert core == json.loads((exp/"checkpoints.json").read_bytes())["core_sha256"]
        entry = exp/"runs"/origin
        primary = load_checked(entry, core)
        original = digest(entry/"canonical.duckdb")
        pointer = ROOT/"data_artifacts/dashboard_current.json"
        before = digest(pointer)
        target = exp/"w6_checks"/("P5-"+engine+"-"+uuid4().hex[:12])
        target.mkdir(parents=True, exist_ok=False)
        harness = freeze_harness(target)
        report = trial(exp, origin, engine, rep, target)
        assert core_fingerprint()==core and digest(pointer)==before and original==report["database_sha256"]
        report.update(status="passed", candidate=engine, trial_id=target.name, origin_trial=origin,
                      core_sha256=core, dataset_sha256=primary["dataset_sha256"], harness_sha256=harness,
                      fixture_unchanged=True, production_pointer_unchanged=True, business_source_unchanged=True,
                      queries_equal=True, scope=SCOPE, ranking_eligible=False)
        atomic_json(target/"w6_validation.json", report)
    else:
        target = (exp/"presto_checks"/role).resolve()
        assert engine == "presto" and target.parent == exp/"presto_checks" and target.name.startswith("P5-presto-")
        atomic_json(target/"answers.json", trial(exp, origin, engine, rep, target))


if __name__ == "__main__":
    run(current(sys.argv[1]).resolve(), *sys.argv[2:5], int(sys.argv[5]))
