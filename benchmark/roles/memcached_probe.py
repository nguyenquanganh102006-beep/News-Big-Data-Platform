"""Native Memcached/Redis cache gates against the complete Gold query pack.

Functional only: no N5 comparison, capacity conclusion or production integration.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import shutil
import sys
import threading
import time
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / 'src'), str(Path(__file__).parent)]
import duckdb
from a2.config import atomic_json
from artifact_io import export_evidence
from checked_trial import load_checked
from experiment import current, core_fingerprint, digest, freeze_harness
from query_cache import Memcached, RedisCache, cached, key
from query_pack import QUERIES, prepare, results
from serving_snapshot import canonical


def run(args):
    backend = args.backend
    expected_version = {'memcached': '1.6.33', 'redis': '7.4.2'}[backend]
    experiment = current(args.experiment).resolve()
    assert Path(args.origin).name == args.origin
    source = json.loads((experiment / 'checkpoints.json').read_text())['core_sha256']
    assert core_fingerprint() == source
    primary = load_checked(experiment / 'runs' / args.origin, source)
    source_db = experiment / 'runs' / args.origin / 'canonical.duckdb'
    source_sha = digest(source_db)
    pointer = ROOT / 'data_artifacts/dashboard_current.json'
    pointer_sha = digest(pointer)
    name = 'P5-' + backend + '-cache-' + datetime.now(timezone.utc).strftime('%H%M%S') + '-' + uuid4().hex[:6]
    work = Path('/work') / experiment.name / name
    work.mkdir(parents=True, exist_ok=False)
    target = experiment / 'cache_checks' / name
    report = {'trial_id': name, 'status': 'running', 'candidate': backend + '-query-control',
              'core_sha256': source, 'origin_trial': args.origin, 'dataset_sha256': primary['dataset_sha256'],
              'source_database_sha256': source_sha, 'harness_sha256': freeze_harness(work),
              'ranking_eligible': False,
              'scope': 'Full normalized Gold query pack cached by immutable generation; synthetic private update, delayed old fill, TTL and eviction controls. Not a durable store, N5, production integration or performance comparison.',
              'transport': ('Basic text protocol; one TCP connection per operation, including connection cost'
                            if backend == 'memcached' else 'redis-py pooled RESP; not a protocol-neutral timing comparison')}
    try:
        client = Memcached() if backend == 'memcached' else RedisCache()
        assert client.version() == expected_version
        limits = {item: (Path('/sys/fs/cgroup') / item).read_text().strip()
                  for item in ('cpu.max', 'memory.max')}
        quota, period = map(int, limits['cpu.max'].split())
        assert quota == period and int(limits['memory.max']) == 4 * 1024**3
        report['runtime'] = {'version': client.version(), 'worker_limits': limits}
        if backend == 'redis':
            configuration = client.configuration()
            assert configuration == {'appendonly': 'no', 'save': '', 'maxmemory': str(512 * 1024**2),
                                     'maxmemory-policy': 'allkeys-lru'}, configuration
            report['runtime']['cache_configuration'] = configuration
        old_db = work / 'generation_0.duckdb'
        new_db = work / 'generation_1.duckdb'
        report['materialization'] = prepare(source_db, old_db)
        shutil.copy2(old_db, new_db)
        event = '__p5_cache_synthetic_' + uuid4().hex
        with duckdb.connect(str(new_db)) as db:
            db.execute('BEGIN')
            db.execute('''INSERT INTO events SELECT ?,first_published_at,NULL,NULL,country,region,
                          city,province,district,recorded_day,recorded_month FROM events LIMIT 1''', [event])
            assert db.execute('SELECT count(*) FROM events WHERE event_id=?', [event]).fetchone()[0] == 1
            db.execute("INSERT INTO articles VALUES(?,?,'Declared cache test fixture',TIMESTAMPTZ '2026-12-18 00:00:00+00')", [event, '__p5_synthetic__'])
            db.execute('INSERT INTO event_articles VALUES(?,?)', [event, event])
            db.execute('UPDATE generation SET value=1')
            db.execute('COMMIT')
            db.execute('CHECKPOINT')
        databases = [old_db, new_db]
        generations = [digest(path) for path in databases]
        expected = []
        for database in databases:
            with duckdb.connect(str(database), read_only=True) as db:
                db.execute("SET TimeZone='UTC'")
                expected.append(results(db))
        assert expected[0]['overview'] != expected[1]['overview']
        atomic_json(work / 'expected_query_results.json', expected)
        namespace = 'role:p5:' + uuid4().hex
        identity = {'queries': QUERIES, 'parameters': {}, 'logical_result_version': 1}
        sql_calls = [0, 0]
        def compute(index):
            sql_calls[index] += 1
            with duckdb.connect(str(databases[index]), read_only=True) as db:
                db.execute("SET TimeZone='UTC'")
                db.execute('BEGIN')
                answer = results(db)
                db.execute('COMMIT')
                return answer
        observed = []
        for index, (generation, answer) in enumerate(zip(generations, expected)):
            observed.append(cached(client, namespace, generation, identity, lambda index=index: compute(index)))
            def no_sql():
                raise AssertionError('Cache hit unexpectedly recomputed')
            observed.append(cached(client, namespace, generation, identity, no_sql))
            assert canonical(observed[-2][0]) == canonical(answer) and observed[-2][1] == 'miss'
            assert canonical(observed[-1][0]) == canonical(answer) and observed[-1][1] == 'hit'
        assert sql_calls == [1, 1]
        report['query_results_equal'] = True
        # Publish new first, then let an old in-flight reader fill. The old
        # generation has its own key; callers never take a version from cache.
        race_namespace = 'role:p5:' + uuid4().hex
        ready, release = threading.Event(), threading.Event()
        failures = []
        def delayed():
            ready.set()
            if not release.wait(30):
                raise TimeoutError('Delayed fill was not released')
            return compute(0)
        def old_fill():
            try:
                received, outcome = cached(client, race_namespace, generations[0], identity, delayed)
                assert canonical(received) == canonical(expected[0]) and outcome == 'miss'
            except BaseException as error:
                failures.append(repr(error))
        thread = threading.Thread(target=old_fill)
        thread.start()
        try:
            assert ready.wait(15)
            received, outcome = cached(client, race_namespace, generations[1], identity, lambda: compute(1))
            assert canonical(received) == canonical(expected[1]) and outcome == 'miss'
        finally:
            release.set()
            thread.join(30)
        assert not thread.is_alive() and not failures, failures
        received, outcome = cached(client, race_namespace, generations[1], identity, no_sql)
        assert canonical(received) == canonical(expected[1]) and outcome == 'hit'
        report['generation_invalidation_checked'] = True
        report['delayed_old_fill_checked'] = True
        # Explicit delete models a missing/evicted item; it does not claim a
        # memory-pressure eviction experiment. No flush_all touches other keys.
        assert client.delete(key(namespace, generations[1], identity))
        received, outcome = cached(client, namespace, generations[1], identity, lambda: compute(1))
        assert canonical(received) == canonical(expected[1]) and outcome == 'miss'
        report['eviction_miss_checked'] = True
        ttl_key = key(namespace, generations[1], ['ttl-control'])
        payload = 'NULL ≠ 0; Hà Nội\r\nEND\r\n'.encode('utf-8')
        client.set(ttl_key, payload, ttl=2)
        assert client.get(ttl_key) == payload
        deadline = time.monotonic() + 10
        while client.get(ttl_key) is not None:
            assert time.monotonic() < deadline, 'Native TTL did not expire'
            time.sleep(.2)
        report['native_ttl_checked'] = True
        assert sql_calls == [2, 3]
        report['miss_sql_evaluations'] = sql_calls
        report['generation_sha256'] = generations
        report['query_pack_sha256'] = hashlib.sha256(canonical(identity).encode()).hexdigest()
        assert [digest(path) for path in databases] == generations
        report['private_generations_unchanged'] = True
        report['status'] = 'passed'
    except BaseException as error:
        report.update(status='failed', error=repr(error))
        raise
    finally:
        report['business_source_unchanged'] = core_fingerprint() == source
        report['production_pointer_unchanged'] = digest(pointer) == pointer_sha
        report['source_database_unchanged'] = digest(source_db) == source_sha
        if not all(report[item] for item in ('business_source_unchanged', 'production_pointer_unchanged', 'source_database_unchanged')):
            report['status'] = 'invalid'
        report['finished_at'] = datetime.now(timezone.utc).isoformat()
        atomic_json(work / 'cache_validation.json', report)
        export_evidence(work, target)
        shutil.copy2(work / 'cache_validation.json', target / 'cache_validation.json')
    assert report['status'] == 'passed'
    print(json.dumps({'report': str(target / 'cache_validation.json'), 'status': report['status']}), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--experiment', required=True)
    parser.add_argument('--origin', required=True)
    parser.add_argument('--backend', choices=['memcached', 'redis'], default='memcached')
    run(parser.parse_args())
