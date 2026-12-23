"""Compare Spark SQL and DuckDB answers on private normalized W3 facts."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'src'), str(Path(__file__).parent)]
import duckdb
from a2.config import atomic_json
from checked_trial import load_checked
from dashboard_queries import workload, execute
from experiment import current, core_fingerprint, digest, freeze_harness
from query_pack import prepare, logical_result
from serving_snapshot import canonical


def normalize(rows):
    # Spark returns naive Python timestamps in the process timezone (set to UTC).
    def utc(value):
        if isinstance(value, datetime):
            if value.tzinfo is None:
                return value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc)
        return value
    return logical_result([[utc(value) for value in row] for row in rows])


def spark_sql(sql):
    # The two engines have opposite default null ordering for ascending keys.
    for column in ('recorded_day', 'recorded_month', 'source', 'status'):
        sql = sql.replace('ORDER BY ' + column, 'ORDER BY ' + column + ' NULLS LAST')
    return sql.replace('position(lower(?) IN lower(title))', 'instr(lower(title), lower(?))')


def fingerprint(rows):
    return hashlib.sha256(canonical(rows).encode()).hexdigest()


def export_tables(connection, work):
    tables = {}
    for name in ('articles', 'events', 'event_articles', 'match_reviews'):
        path = work / (name + '.parquet')
        connection.execute(f"COPY {name} TO ? (FORMAT PARQUET)", [str(path)])
        tables[name] = dict(sha256=digest(path), bytes=path.stat().st_size)
    return tables


def run(args):
    from pyspark.sql import SparkSession
    os.environ['TZ'] = 'UTC'
    time.tzset()
    experiment = current(args.experiment).resolve()
    source = core_fingerprint()
    assert source == json.loads((experiment / 'checkpoints.json').read_text())['core_sha256']
    origin = (experiment / 'runs' / args.origin).resolve()
    assert origin.parent == experiment / 'runs'
    primary = load_checked(origin, source)
    database = origin / 'canonical.duckdb'
    pointer = ROOT / 'data_artifacts/dashboard_current.json'
    original, pointer_sha = digest(database), digest(pointer)
    trial = 'P5-spark-sql-' + uuid4().hex[:12]
    work = Path('/work') / experiment.name / trial
    target = experiment / 'query_checks' / trial
    for folder in (work, target):
        folder.mkdir(parents=True, exist_ok=False)
    report = dict(trial_id=trial, status='running', candidate='spark-sql-parquet',
                  origin_trial=args.origin, core_sha256=source, dataset_sha256=primary['dataset_sha256'],
                  source_database_sha256=original, harness_sha256=freeze_harness(target),
                  ranking_eligible=False, queries={},
                  scope='Single-host SQL equivalence on W3 normalized facts. Timings are diagnostics only.')
    spark = None
    try:
        normalized = work / 'facts.duckdb'
        report['setup'] = prepare(database, normalized)
        with duckdb.connect(str(normalized), read_only=True) as db:
            db.execute("SET TimeZone='UTC'")
            event = db.execute('''SELECT event_id FROM event_articles GROUP BY event_id
                ORDER BY count(DISTINCT article_key) DESC, event_id LIMIT 1''').fetchone()[0]
            queries = workload(event)
            expected = execute(db, queries)
            assert len(queries) == 14 and expected['event_articles']
            started = time.perf_counter()
            report['tables'] = export_tables(db, work)
            report['conversion_seconds'] = time.perf_counter() - started
            started = time.perf_counter()
            spark = (SparkSession.builder.master('local[2]').appName(trial)
                     .config('spark.ui.enabled', 'false')
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.shuffle.partitions', '2')
                     .config('spark.sql.warehouse.dir', str(work / 'warehouse')).getOrCreate())
            report['startup_seconds'] = time.perf_counter() - started
            report['spark_version'] = spark.version
            assert spark.version == '3.5.6'
            for name, info in report['tables'].items():
                frame = spark.read.parquet(str(work / (name + '.parquet')))
                frame.createOrReplaceTempView(name)
                cursor = db.execute('SELECT * FROM ' + name)
                assert frame.columns == [field[0] for field in cursor.description]
                control = sorted(map(canonical, normalize(cursor.fetchall())))
                observed = sorted(map(canonical, normalize(frame.collect())))
                assert control == observed, name
                info.update(rows=len(control), logical_sha256=fingerprint(control))
            report['all_facts_equal'] = True
            for name, (sql, params) in queries.items():
                statement = spark_sql(sql)
                started = time.perf_counter()
                received = normalize(spark.sql(statement, args=params or None).collect())
                report['queries'][name] = dict(seconds=time.perf_counter() - started,
                    rows=len(received), expected_sha256=fingerprint(expected[name]),
                    actual_sha256=fingerprint(received), statement_sha256=fingerprint([statement, params]))
                assert canonical(received) == canonical(expected[name]), name
            report['queries_equal'] = True
        spark.stop()
        spark = None
        report['status'] = 'passed'
    except BaseException as error:
        report.update(status='failed', error=repr(error))
        raise
    finally:
        report['business_source_unchanged'] = core_fingerprint() == source
        report['production_pointer_unchanged'] = digest(pointer) == pointer_sha
        report['source_database_unchanged'] = digest(database) == original
        if not all(report[k] for k in ('business_source_unchanged', 'production_pointer_unchanged',
                                       'source_database_unchanged')):
            report['status'] = 'invalid'
        atomic_json(target / 'spark_sql_validation.json', report)
        if spark is not None:
            spark.stop()
    assert report['status'] == 'passed'


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--origin', required=True)
    run(parser.parse_args())
